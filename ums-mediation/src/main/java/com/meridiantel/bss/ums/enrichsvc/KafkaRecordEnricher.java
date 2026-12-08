package com.meridiantel.bss.ums.enrichsvc;

import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.meridiantel.bss.ums.avro.EnrichRequestEvent;
import com.meridiantel.bss.ums.avro.EnrichStatus;
import com.meridiantel.bss.ums.avro.EnrichedBatchEvent;
import com.meridiantel.bss.ums.avro.EnrichedRecordEvent;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;
import com.meridiantel.bss.ums.contract.EnrichmentMapper;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.RejectException;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.RecordEnricher;

/**
 * {@link RecordEnricher} backed by enrichment-svc. Each {@link #enrich} call sends the record as a
 * one-record usage.enrich batch and waits for its reply: usage.enriched (the enrichment fields are
 * copied onto the record), usage.rejected (R10 / R20, rethrown as the same RejectException), and the
 * usage.enriched.batches event. Answering record by record keeps StreamProcessor exactly as it is:
 * the UMS-301 dedup registration after enrichment still sees each record's outcome before the next
 * record is checked.
 * <p>
 * One reader thread, positioned at the end of the reply topics before the first request, completes
 * the waiting calls by batch id (stream threads enrich concurrently); no consumer group or offset is
 * kept. A FAILED batch or a timeout is an unchecked exception, like an unexpected error of the local
 * enricher: StreamProcessor moves the file to error/.
 */
public class KafkaRecordEnricher extends RecordEnricher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaRecordEnricher.class);
    private static final List<String> REPLY_TOPICS =
            List.of(UmsTopics.USAGE_ENRICHED, UmsTopics.USAGE_REJECTED, UmsTopics.USAGE_ENRICHED_BATCHES);

    private final String bootstrapServers;
    private final Duration timeout;
    private final Map<String, Pending> pending = new ConcurrentHashMap<>();

    private KafkaProducer<String, byte[]> producer;
    private KafkaConsumer<String, byte[]> consumer;
    private Thread reader;
    private volatile boolean closed;

    public KafkaRecordEnricher(String bootstrapServers, Duration timeout) {
        this.bootstrapServers = bootstrapServers;
        this.timeout = timeout;
    }

    @Override
    public void enrich(UsageRecord u, StreamConfig cfg) throws RejectException {
        long deadline = nowMs() + timeout.toMillis();
        KafkaProducer<String, byte[]> p = start(deadline);
        String batchId = UUID.randomUUID().toString();
        EnrichRequestEvent req = EnrichRequestEvent.newBuilder().setBatchId(batchId)
                .setSourceStream(u.getSourceStream()).setSourceFile(u.getSourceFile())
                .setTimezone(cfg.getTimezone()).setRecords(List.of(UsageRecordMapper.toAvro(u))).build();
        String key = UmsTopics.key(u.getSourceStream(), u.getSourceFile());
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(UmsTopics.USAGE_ENRICH, key,
                UmsWireCodec.USAGE_ENRICH.encode(req));
        r.headers().add(UmsTopics.HEADER_SCHEMA,
                UmsWireCodec.USAGE_ENRICH.schemaHeader().getBytes(StandardCharsets.US_ASCII));

        Pending reply = new Pending(1);
        pending.put(batchId, reply);
        try {
            p.send(r).get(Math.max(1, deadline - nowMs()), TimeUnit.MILLISECONDS);
            if (!reply.await(deadline)) {
                throw new IllegalStateException("enrichment-svc did not enrich " + key + " record "
                        + u.getSourcePosition() + " within " + timeout + " (batch " + batchId + ")");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted waiting for enrichment-svc", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("cannot send " + key + " to " + UmsTopics.USAGE_ENRICH + ": " + e, e);
        } finally {
            pending.remove(batchId);
        }
        reply.apply(u);
    }

    private synchronized KafkaProducer<String, byte[]> start(long deadline) {
        if (closed) {
            throw new IllegalStateException("enricher closed");
        }
        if (producer != null) {
            return producer;
        }
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        cp.put(ConsumerConfig.CLIENT_ID_CONFIG, "ums-mediation-enrich");
        cp.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        KafkaConsumer<String, byte[]> c = new KafkaConsumer<>(cp, new StringDeserializer(), new ByteArrayDeserializer());
        try {
            partitions(c, UmsTopics.USAGE_ENRICH, deadline);
            List<TopicPartition> tps = new ArrayList<>();
            for (String t : REPLY_TOPICS) {
                tps.addAll(partitions(c, t, deadline));
            }
            c.assign(tps);
            c.seekToEnd(tps);
            tps.forEach(c::position);
        } catch (RuntimeException e) {
            c.close();
            throw e;
        }
        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        pp.put(ProducerConfig.CLIENT_ID_CONFIG, "ums-mediation-enrich");
        pp.put(ProducerConfig.ACKS_CONFIG, "all");
        pp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        consumer = c;
        producer = new KafkaProducer<>(pp, new StringSerializer(), new ByteArraySerializer());
        reader = new Thread(this::read, "enrich-replies");
        reader.setDaemon(true);
        reader.start();
        log.info("Enriching through enrichment-svc at {}", bootstrapServers);
        return producer;
    }

    private void read() {
        while (!closed) {
            try {
                for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
                    dispatch(r);
                }
            } catch (WakeupException e) {
                break;
            } catch (RuntimeException e) {
                log.warn("Reading enrichment-svc replies failed, retrying: {}", e.toString());
                pause(500);
            }
        }
        consumer.close();
    }

    private void dispatch(ConsumerRecord<String, byte[]> r) {
        try {
            switch (r.topic()) {
                case UmsTopics.USAGE_ENRICHED -> {
                    EnrichedRecordEvent e = UmsWireCodec.USAGE_ENRICHED.decode(r.value());
                    Pending p = pending.get(e.getBatchId());
                    if (p != null) p.enriched(e);
                }
                case UmsTopics.USAGE_REJECTED -> {
                    UsageRejectedEvent e = UmsWireCodec.USAGE_REJECTED.decode(r.value());
                    Pending p = pending.get(e.getHandoffId());
                    if (p != null) p.rejected(e);
                }
                default -> {
                    EnrichedBatchEvent e = UmsWireCodec.USAGE_ENRICHED_BATCHES.decode(r.value());
                    Pending p = pending.get(e.getBatchId());
                    if (p != null) p.done(e);
                }
            }
        } catch (UncheckedIOException e) {
            log.warn("Ignoring unreadable {} message at offset {}: {}", r.topic(), r.offset(), e.getMessage());
        }
    }

    /** enrichment-svc creates the topics; wait for them (e.g. both started by docker compose). */
    private List<TopicPartition> partitions(KafkaConsumer<String, byte[]> c, String topic, long deadline) {
        List<PartitionInfo> parts = null;
        while (parts == null || parts.isEmpty()) {
            long left = deadline - nowMs();
            if (left <= 0) {
                throw new IllegalStateException("Kafka topic " + topic + " not available at " + bootstrapServers);
            }
            try {
                parts = c.partitionsFor(topic, Duration.ofMillis(Math.min(left, 5000)));
            } catch (org.apache.kafka.common.errors.TimeoutException e) {
                parts = null;
            }
            if (parts == null || parts.isEmpty()) {
                pause(Math.min(left, 500));
            }
        }
        List<TopicPartition> tps = new ArrayList<>();
        for (PartitionInfo pi : parts) {
            tps.add(new TopicPartition(topic, pi.partition()));
        }
        return tps;
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (reader != null) {
            consumer.wakeup();
            try {
                reader.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            producer.close(Duration.ofSeconds(5));
        }
    }

    /** Monotonic: the golden-master harness freezes the wall clock (libfaketime). */
    private static long nowMs() {
        return System.nanoTime() / 1_000_000L;
    }

    private static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** The replies to one request; the three topics are consumed independently, so arrival order varies. */
    private static final class Pending {
        private final Object[] byIndex;
        private int received;
        private EnrichedBatchEvent done;
        private String inconsistent;

        Pending(int records) {
            byIndex = new Object[records];
        }

        synchronized void enriched(EnrichedRecordEvent e) {
            put(e.getRecordIndex(), e.getBatchRecordCount(), e);
        }

        synchronized void rejected(UsageRejectedEvent e) {
            put(e.getRecordIndex(), e.getFileRecordCount(), e);
        }

        synchronized void done(EnrichedBatchEvent e) {
            done = e;
            notifyAll();
        }

        private void put(int index, int count, Object reply) {
            if (count != byIndex.length || index < 0 || index >= count) {
                inconsistent = "record " + index + " of " + count + " (expected " + byIndex.length + ")";
            } else {
                if (byIndex[index] == null) {
                    received++;
                }
                byIndex[index] = reply;
            }
            notifyAll();
        }

        private boolean complete() {
            return inconsistent != null
                    || (done != null && received == done.getRecordCount() + done.getRejectedCount());
        }

        synchronized boolean await(long deadline) throws InterruptedException {
            while (!complete()) {
                long left = deadline - nowMs();
                if (left <= 0) {
                    return false;
                }
                wait(left);
            }
            return true;
        }

        synchronized void apply(UsageRecord u) throws RejectException {
            if (inconsistent != null) {
                throw new IllegalStateException("inconsistent enrichment-svc reply: " + inconsistent);
            }
            if (done.getStatus() == EnrichStatus.FAILED) {
                throw new IllegalStateException(done.getError());
            }
            Object reply = byIndex[0];
            if (reply instanceof UsageRejectedEvent rej) {
                throw new RejectException(rej.getReasonCode(), rej.getReason());
            }
            EnrichmentMapper.apply(((EnrichedRecordEvent) reply).getEnrichment(), u);
        }
    }
}

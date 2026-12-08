package com.meridiantel.bss.ums.billingsvc;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.meridiantel.bss.ums.avro.BillcoreFileEvent;
import com.meridiantel.bss.ums.avro.BillcoreStatus;
import com.meridiantel.bss.ums.avro.BillingFileEvent;
import com.meridiantel.bss.ums.avro.UsageBillingEvent;
import com.meridiantel.bss.ums.contract.BillingRecordMapper;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.output.BillingSink;

/**
 * {@link BillingSink} backed by {@code billcore-udr-adapter}: buffers a file's postpaid records
 * in order, publishes them + {@link BillingFileEvent} in one Kafka transaction on {@link #finish()},
 * and waits for {@code billcore-udr-adapter}'s committed {@link BillcoreFileEvent} on
 * {@code usage.billcore.files}. If an error aborts processing before {@link #finish()},
 * {@link #close()} discards the buffer without publishing anything.
 */
public class KafkaBillingSink implements BillingSink {

    private static final Logger log = LoggerFactory.getLogger(KafkaBillingSink.class);

    private final String bootstrapServers;
    private final Duration timeout;
    private final StreamConfig cfg;
    private final String sourceFile;
    private final List<UsageRecord> records = new ArrayList<>();
    private boolean finished;

    public KafkaBillingSink(String bootstrapServers, Duration timeout, StreamConfig cfg, String sourceFile) {
        this.bootstrapServers = bootstrapServers;
        this.timeout = timeout;
        this.cfg = cfg;
        this.sourceFile = sourceFile != null ? sourceFile : cfg.getName();
    }

    @Override
    public void write(UsageRecord u) {
        records.add(u);
    }

    @Override
    public void finish() throws IOException {
        if (finished) {
            return;
        }
        finished = true;
        long deadline = nowMs() + timeout.toMillis();
        String handoffId = UUID.randomUUID().toString();
        String key = UmsTopics.key(cfg.getName(), sourceFile);

        try (KafkaConsumer<String, byte[]> consumer = newConsumer(cfg.getName())) {
            List<TopicPartition> tps = partitions(consumer, UmsTopics.USAGE_BILLCORE_FILES, deadline);
            consumer.assign(tps);
            consumer.seekToEnd(tps);
            tps.forEach(consumer::position);

            publishTransaction(handoffId, key);
            log.info("{}: published {} postpaid records for {} to billcore-udr-adapter ({})",
                    cfg.getName(), records.size(), sourceFile, handoffId);

            BillcoreFileEvent done = awaitCompletion(consumer, handoffId, deadline);
            if (done.getStatus() == BillcoreStatus.FAILED) {
                throw new IOException("billcore-udr-adapter failed for " + sourceFile + ": " + done.getError());
            }
            if (done.getStatus() == BillcoreStatus.WRITTEN) {
                log.info("{}: billcore-udr-adapter wrote {} ({} records, seq={})",
                        cfg.getName(), done.getOutputFile(), done.getRecordCount(), done.getFileSeq());
            }
        }
    }

    @Override
    public void close() {
        records.clear();
    }

    private void publishTransaction(String handoffId, String key) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "ums-mediation-billing-" + cfg.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "ums-mediation-billing-" + handoffId);

        int n = records.size();
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(p, new StringSerializer(), new ByteArraySerializer())) {
            producer.initTransactions();
            producer.beginTransaction();
            for (int i = 0; i < n; i++) {
                UsageBillingEvent ev = UsageBillingEvent.newBuilder()
                        .setHandoffId(handoffId)
                        .setRecordIndex(i)
                        .setFileRecordCount(n)
                        .setRecord(BillingRecordMapper.toAvro(records.get(i)))
                        .build();
                producer.send(record(UmsWireCodec.USAGE_BILLING, key, UmsWireCodec.USAGE_BILLING.encode(ev)));
            }
            BillingFileEvent eof = BillingFileEvent.newBuilder()
                    .setHandoffId(handoffId)
                    .setSourceStream(cfg.getName())
                    .setSourceFile(sourceFile)
                    .setTimezone(cfg.getTimezone())
                    .setRecordCount(n)
                    .build();
            producer.send(record(UmsWireCodec.USAGE_BILLING_FILES, key, UmsWireCodec.USAGE_BILLING_FILES.encode(eof)));
            producer.commitTransaction();
        }
    }

    private BillcoreFileEvent awaitCompletion(
            KafkaConsumer<String, byte[]> consumer, String handoffId, long deadline) throws IOException {
        while (true) {
            long left = deadline - nowMs();
            if (left <= 0) {
                throw new IOException("billcore-udr-adapter did not complete " + sourceFile + " within " + timeout
                        + " (handoff " + handoffId + ")");
            }
            for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(Math.min(left, 200)))) {
                BillcoreFileEvent e = UmsWireCodec.USAGE_BILLCORE_FILES.decode(r.value());
                if (handoffId.equals(e.getHandoffId())) {
                    return e;
                }
            }
        }
    }

    private static ProducerRecord<String, byte[]> record(UmsWireCodec<?> codec, String key, byte[] value) {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(codec.topic(), key, value);
        r.headers().add(UmsTopics.HEADER_SCHEMA, codec.schemaHeader().getBytes(StandardCharsets.US_ASCII));
        return r;
    }

    private KafkaConsumer<String, byte[]> newConsumer(String stream) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, "ums-mediation-billing-" + stream);
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer());
    }

    private List<TopicPartition> partitions(
            KafkaConsumer<String, byte[]> consumer, String topic, long deadline) throws IOException {
        List<PartitionInfo> parts = null;
        while (parts == null || parts.isEmpty()) {
            long left = deadline - nowMs();
            if (left <= 0) {
                throw new IOException("Kafka topic " + topic + " not available at " + bootstrapServers);
            }
            try {
                parts = consumer.partitionsFor(topic, Duration.ofMillis(Math.min(left, 5000)));
            } catch (org.apache.kafka.common.errors.TimeoutException e) {
                parts = null;
            }
            if (parts == null || parts.isEmpty()) {
                sleep(Math.min(left, 500));
            }
        }
        List<TopicPartition> tps = new ArrayList<>(parts.size());
        for (PartitionInfo pi : parts) {
            tps.add(new TopicPartition(topic, pi.partition()));
        }
        return tps;
    }

    /** Monotonic clock: libfaketime freezes wall clock in golden-master runs. */
    private static long nowMs() {
        return System.nanoTime() / 1_000_000L;
    }

    private static void sleep(long ms) throws IOException {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted waiting for billcore-udr-adapter", e);
        }
    }
}

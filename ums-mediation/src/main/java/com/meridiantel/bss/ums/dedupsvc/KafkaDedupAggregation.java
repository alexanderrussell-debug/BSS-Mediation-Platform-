package com.meridiantel.bss.ums.dedupsvc;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.meridiantel.bss.ums.avro.DedupFileEvent;
import com.meridiantel.bss.ums.avro.DedupMarkEvent;
import com.meridiantel.bss.ums.avro.DedupOutcome;
import com.meridiantel.bss.ums.avro.DedupResultEvent;
import com.meridiantel.bss.ums.avro.DedupStatus;
import com.meridiantel.bss.ums.avro.NormalizedRecordEvent;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.DedupAggregationStage.Outcome;
import com.meridiantel.bss.ums.process.DedupAggregationStage.Result;

/**
 * ums.dedup.mode=kafka: the dedup + aggregate stage runs in dedup-aggregation-svc. Per file, the
 * normalized records go to usage.normalized in one transaction; the service answers segment by
 * segment on usage.deduped / usage.dedup.files (PASS, DUPLICATE, HELD in record order) and
 * StreamProcessor enriches the PASS records and sends the survivors back on usage.dedup.marks,
 * so only enriched records are registered (UMS-301). dedup.ser / pending.ser are the service's.
 * <p>
 * Like KafkaDecoder, each file's consumer is positioned at the end of the answer topics before
 * sending, keeps no group or offsets, and uses the monotonic clock (the golden-master harness
 * freezes the wall clock). A FAILED file or a timeout is an IOException: the file goes to error/.
 */
public class KafkaDedupAggregation implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaDedupAggregation.class);
    private static final List<String> TOPICS = List.of(UmsTopics.USAGE_DEDUPED, UmsTopics.USAGE_DEDUP_FILES);

    private final String bootstrapServers;
    private final Duration timeout;
    /** one transactional producer per stream (streams run in parallel threads, files of a stream in sequence) */
    private final Map<String, KafkaProducer<String, byte[]>> producers = new HashMap<>();
    private final String instance = UUID.randomUUID().toString();

    public KafkaDedupAggregation(String bootstrapServers, Duration timeout) {
        this.bootstrapServers = bootstrapServers;
        this.timeout = timeout;
    }

    /** Sends the file's records; {@link FileSession#next()} returns the first segment's results. */
    public FileSession open(StreamConfig cfg, String sourceFile, int[] recordIndexes, List<UsageRecord> records)
            throws IOException {
        KafkaConsumer<String, byte[]> consumer = newConsumer(cfg.getName());
        try {
            long deadline = nowMs() + timeout.toMillis();
            List<TopicPartition> tps = partitions(consumer, deadline);
            consumer.assign(tps);
            consumer.seekToEnd(tps);
            tps.forEach(consumer::position);
            FileSession s = new FileSession(cfg.getName(), UmsTopics.key(cfg.getName(), sourceFile), consumer);
            int n = records.size();
            s.send(cfg.getName(), (ops, key) -> {
                for (int i = 0; i < n; i++) {
                    ops.add(record(UmsWireCodec.USAGE_NORMALIZED, key, UmsWireCodec.USAGE_NORMALIZED.encode(
                            NormalizedRecordEvent.newBuilder().setFileId(s.fileId).setRecordIndex(recordIndexes[i])
                                    .setRecordCount(n).setRecord(UsageRecordMapper.toAvro(records.get(i))).build())));
                }
            });
            log.info("{}: {} records of {} sent to dedup-aggregation-svc ({})", cfg.getName(), n, sourceFile, s.fileId);
            return s;
        } catch (IOException | RuntimeException e) {
            consumer.close();
            throw e;
        }
    }

    @Override
    public synchronized void close() {
        producers.values().forEach(KafkaProducer::close);
        producers.clear();
    }

    private interface Batch {
        void fill(List<ProducerRecord<String, byte[]>> ops, String key);
    }

    /** One file's conversation with the service. */
    public final class FileSession implements AutoCloseable {

        final String fileId = UUID.randomUUID().toString();
        private final String stream;
        private final String key;
        private final KafkaConsumer<String, byte[]> consumer;
        private final Map<Integer, DedupFileEvent> events = new HashMap<>();
        private final List<DedupResultEvent> results = new ArrayList<>();
        private DedupFileEvent failed;
        private int segment;
        private boolean done;

        FileSession(String stream, String key, KafkaConsumer<String, byte[]> consumer) {
            this.stream = stream;
            this.key = key;
            this.consumer = consumer;
        }

        /** @return the current segment's results, in record order */
        public List<Result> next() throws IOException {
            DedupFileEvent e = await(segment);
            if (e.getStatus() != DedupStatus.OPEN) {
                throw new IOException("dedup-aggregation-svc: unexpected " + e.getStatus() + " for segment " + segment);
            }
            long deadline = nowMs() + timeout.toMillis();
            while (true) {
                List<DedupResultEvent> l = new ArrayList<>();
                for (DedupResultEvent r : results) {
                    if (r.getSegment() == segment) {
                        l.add(r);
                    }
                }
                if (l.size() >= e.getResultCount()) {
                    l.sort(Comparator.comparingInt(DedupResultEvent::getRecordIndex));
                    List<Result> out = new ArrayList<>(l.size());
                    for (DedupResultEvent r : l) {
                        Outcome o = Outcome.valueOf(r.getOutcome().name());
                        out.add(new Result(r.getRecordIndex(), o,
                                r.getOutcome() == DedupOutcome.PASS ? UsageRecordMapper.fromAvro(r.getRecord()) : null));
                    }
                    return out;
                }
                poll(deadline, "results of segment " + segment);
            }
        }

        /**
         * Registers the PASS records of the current segment that survived enrichment.
         * @return per index whether it was new (false: a duplicate, as markProcessed)
         */
        public boolean[] mark(List<Integer> recordIndexes) throws IOException {
            int seg = segment;
            send(stream, (ops, k) -> ops.add(record(UmsWireCodec.USAGE_DEDUP_MARKS, k, UmsWireCodec.USAGE_DEDUP_MARKS.encode(
                    DedupMarkEvent.newBuilder().setFileId(fileId).setSegment(seg).setRecordIndexes(recordIndexes).build()))));
            DedupFileEvent e = await(seg + 1);
            if (e.getMarked().size() != recordIndexes.size()) {
                throw new IOException("dedup-aggregation-svc answered " + e.getMarked().size() + " marks for "
                        + recordIndexes.size() + " (segment " + seg + ")");
            }
            boolean[] m = new boolean[recordIndexes.size()];
            for (int i = 0; i < m.length; i++) {
                m[i] = e.getMarked().get(i);
            }
            segment = seg + 1;
            done = e.getStatus() == DedupStatus.COMMITTED;
            return m;
        }

        /** true once the service committed the file (its state is saved) */
        public boolean done() {
            return done;
        }

        @Override
        public void close() {
            consumer.close();
        }

        private DedupFileEvent await(int seg) throws IOException {
            long deadline = nowMs() + timeout.toMillis();
            while (true) {
                if (failed != null) {
                    throw new IOException(failed.getError());
                }
                DedupFileEvent e = events.get(seg);
                if (e != null) {
                    return e;
                }
                poll(deadline, "segment " + seg);
            }
        }

        private void poll(long deadline, String what) throws IOException {
            long left = deadline - nowMs();
            if (left <= 0) {
                throw new IOException("dedup-aggregation-svc did not answer " + what + " of " + key + " within " + timeout
                        + " (file " + fileId + ")");
            }
            for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(Math.min(left, 200)))) {
                if (UmsTopics.USAGE_DEDUP_FILES.equals(r.topic())) {
                    DedupFileEvent e = UmsWireCodec.USAGE_DEDUP_FILES.decode(r.value());
                    if (fileId.equals(e.getFileId())) {
                        if (e.getStatus() == DedupStatus.FAILED) {
                            failed = e;
                        } else {
                            events.putIfAbsent(e.getSegment(), e);
                        }
                    }
                } else {
                    DedupResultEvent e = UmsWireCodec.USAGE_DEDUPED.decode(r.value());
                    if (fileId.equals(e.getFileId())) {
                        results.add(e);
                    }
                }
            }
        }

        void send(String stream, Batch batch) throws IOException {
            List<ProducerRecord<String, byte[]>> ops = new ArrayList<>();
            batch.fill(ops, key);
            KafkaProducer<String, byte[]> p = producer(stream);
            try {
                p.beginTransaction();
                for (ProducerRecord<String, byte[]> r : ops) {
                    p.send(r);
                }
                p.commitTransaction();
            } catch (KafkaException e) {
                dropProducer(stream, p);
                throw new IOException("could not send to dedup-aggregation-svc: " + e, e);
            }
        }
    }

    private synchronized KafkaProducer<String, byte[]> producer(String stream) {
        return producers.computeIfAbsent(stream, s -> {
            Properties p = new Properties();
            p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            p.put(ProducerConfig.CLIENT_ID_CONFIG, "ums-mediation-dedup-" + s);
            p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "ums-mediation-dedup-" + s + "-" + instance);
            p.put(ProducerConfig.LINGER_MS_CONFIG, "0");
            KafkaProducer<String, byte[]> k = new KafkaProducer<>(p, new StringSerializer(), new ByteArraySerializer());
            k.initTransactions();
            return k;
        });
    }

    private synchronized void dropProducer(String stream, KafkaProducer<String, byte[]> p) {
        producers.remove(stream, p);
        try {
            p.close(Duration.ofSeconds(5));
        } catch (RuntimeException e) {
            log.warn("closing producer of " + stream + ": " + e);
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
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, "ums-mediation-dedup-" + stream);
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer());
    }

    /** dedup-aggregation-svc creates the topics; wait for them. */
    private List<TopicPartition> partitions(KafkaConsumer<String, byte[]> consumer, long deadline) throws IOException {
        List<TopicPartition> tps = new ArrayList<>();
        for (String t : TOPICS) {
            List<PartitionInfo> parts = null;
            while (parts == null || parts.isEmpty()) {
                long left = deadline - nowMs();
                if (left <= 0) {
                    throw new IOException("Kafka topic " + t + " not available at " + bootstrapServers);
                }
                try {
                    parts = consumer.partitionsFor(t, Duration.ofMillis(Math.min(left, 5000)));
                } catch (org.apache.kafka.common.errors.TimeoutException e) {
                    parts = null;
                }
                if (parts == null || parts.isEmpty()) {
                    sleep(Math.min(left, 500));
                }
            }
            for (PartitionInfo pi : parts) {
                tps.add(new TopicPartition(t, pi.partition()));
            }
        }
        return tps;
    }

    private static long nowMs() {
        return System.nanoTime() / 1_000_000L;
    }

    private static void sleep(long ms) throws IOException {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted waiting for dedup-aggregation-svc", e);
        }
    }
}

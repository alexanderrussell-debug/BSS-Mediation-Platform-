package com.meridiantel.bss.ums.fraudsvc;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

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

import com.meridiantel.bss.ums.avro.FraudFileEvent;
import com.meridiantel.bss.ums.avro.FraudVerdictEvent;
import com.meridiantel.bss.ums.avro.ScreeningStatus;
import com.meridiantel.bss.ums.contract.FraudCandidateMapper;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.core.ControlTotals;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.output.FraudFeedWriter;
import com.meridiantel.bss.ums.process.FraudStage;

/**
 * {@link FraudStage} backed by fraud-svc (ums.fraud.mode=kafka). The file's screened records are
 * sent to usage.fraud.candidates in one Kafka transaction when the file is complete; the verdicts
 * are read back from usage.fraud (read_committed) and, once fraud-svc has published the file's
 * SCREENED event on usage.fraud.files, the suspicious records' FMS lines are written in candidate
 * order, so the FMS feed and ct.fraud are those of the in-process stage.
 * <p>
 * As with KafkaDecoder, the consumer is positioned at the end of usage.fraud / usage.fraud.files
 * before sending, so it sees exactly this screening's events (no consumer group). A FAILED event,
 * or no answer within ums.fraud.timeout, is an IOException: the file goes to error/ (its other
 * outputs are written, as with any processing error).
 */
public class KafkaFraudStage implements FraudStage, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaFraudStage.class);

    private final String bootstrapServers;
    private final Duration timeout;
    private final String transactionalIdPrefix = "ums-mediation-fraud-" + UUID.randomUUID() + "-";
    /** one transactional producer per stream: streams run in parallel threads */
    private final Map<String, KafkaProducer<String, byte[]>> producers = new ConcurrentHashMap<>();

    public KafkaFraudStage(String bootstrapServers, Duration timeout) {
        this.bootstrapServers = bootstrapServers;
        this.timeout = timeout;
    }

    @Override
    public Screening open(StreamConfig cfg, String fileName, FraudFeedWriter feed, ControlTotals ct) {
        return new KafkaScreening(cfg.getName(), fileName, feed, ct);
    }

    @Override
    public void close() {
        producers.values().forEach(KafkaProducer::close);
        producers.clear();
    }

    private final class KafkaScreening implements Screening {
        private final String stream;
        private final String fileName;
        private final FraudFeedWriter feed;
        private final ControlTotals ct;
        private final List<UsageRecord> candidates = new ArrayList<>();

        KafkaScreening(String stream, String fileName, FraudFeedWriter feed, ControlTotals ct) {
            this.stream = stream;
            this.fileName = fileName;
            this.feed = feed;
            this.ct = ct;
        }

        @Override
        public void screen(UsageRecord u) {
            candidates.add(u);
        }

        @Override
        public void complete() throws IOException {
            if (candidates.isEmpty()) {
                return;
            }
            long deadline = nowMs() + timeout.toMillis();
            String screeningId = UUID.randomUUID().toString();
            FraudVerdictEvent[] verdicts = new FraudVerdictEvent[candidates.size()];
            try (KafkaConsumer<String, byte[]> consumer = newConsumer(stream)) {
                List<TopicPartition> tps = new ArrayList<>(partitions(consumer, UmsTopics.USAGE_FRAUD, deadline));
                tps.addAll(partitions(consumer, UmsTopics.USAGE_FRAUD_FILES, deadline));
                partitions(consumer, UmsTopics.USAGE_FRAUD_CANDIDATES, deadline);
                consumer.assign(tps);
                consumer.seekToEnd(tps);
                tps.forEach(consumer::position);

                send(screeningId);
                log.info("{}: {} records of {} sent to fraud-svc ({})", stream, candidates.size(), fileName, screeningId);

                int received = 0;
                boolean screened = false;
                while (received < verdicts.length || !screened) {
                    long left = deadline - nowMs();
                    if (left <= 0) {
                        throw new IOException("fraud-svc did not screen " + fileName + " within " + timeout + " ("
                                + received + " of " + verdicts.length + " verdicts" + (screened ? ", SCREENED" : "")
                                + ", screening " + screeningId + ")");
                    }
                    for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(Math.min(left, 200)))) {
                        if (UmsTopics.USAGE_FRAUD_FILES.equals(r.topic())) {
                            FraudFileEvent e = UmsWireCodec.USAGE_FRAUD_FILES.decode(r.value());
                            if (!screeningId.equals(e.getScreeningId())) {
                                continue;
                            }
                            if (e.getStatus() == ScreeningStatus.FAILED) {
                                throw new IOException("fraud-svc failed " + fileName + ": " + e.getError());
                            }
                            if (e.getFileRecordCount() != verdicts.length) {
                                throw new IOException("inconsistent fraud-svc SCREENED event for " + fileName + ": "
                                        + e.getFileRecordCount() + " records (expected " + verdicts.length + ")");
                            }
                            screened = true;
                            continue;
                        }
                        FraudVerdictEvent v = UmsWireCodec.USAGE_FRAUD.decode(r.value());
                        if (!screeningId.equals(v.getScreeningId())) {
                            continue;
                        }
                        int i = v.getRecordIndex();
                        if (v.getFileRecordCount() != verdicts.length || i < 0 || i >= verdicts.length) {
                            throw new IOException("inconsistent fraud-svc verdict: record " + i + " of "
                                    + v.getFileRecordCount() + " (expected " + verdicts.length + ")");
                        }
                        if (verdicts[i] == null) {
                            received++;
                        }
                        verdicts[i] = v;
                    }
                }
            }
            for (FraudVerdictEvent v : verdicts) {
                if (v.getSuspicious()) {
                    if (v.getFmsRecord() == null) {
                        throw new IOException("fraud-svc verdict " + v.getRecordIndex() + " of " + fileName
                                + " is suspicious without an FMS record");
                    }
                    feed.write(v.getFmsRecord());
                    ct.fraud++;
                }
            }
        }

        private void send(String screeningId) throws IOException {
            KafkaProducer<String, byte[]> p = producers.computeIfAbsent(stream, KafkaFraudStage.this::newProducer);
            String key = UmsTopics.key(stream, fileName);
            byte[] header = UmsWireCodec.USAGE_FRAUD_CANDIDATES.schemaHeader().getBytes(StandardCharsets.US_ASCII);
            byte[] screening = screeningId.getBytes(StandardCharsets.UTF_8);
            try {
                p.beginTransaction();
                for (int i = 0; i < candidates.size(); i++) {
                    ProducerRecord<String, byte[]> r = new ProducerRecord<>(UmsTopics.USAGE_FRAUD_CANDIDATES, key,
                            UmsWireCodec.USAGE_FRAUD_CANDIDATES.encode(
                                    FraudCandidateMapper.toAvro(screeningId, i, candidates.size(), candidates.get(i))));
                    r.headers().add(UmsTopics.HEADER_SCHEMA, header);
                    r.headers().add(UmsTopics.HEADER_SCREENING_ID, screening);
                    p.send(r);
                }
                p.commitTransaction();
            } catch (KafkaException e) {
                // a failed producer cannot be reused: the next file of the stream gets a new one
                producers.remove(stream);
                p.close(Duration.ZERO);
                throw new IOException("cannot send " + fileName + " to fraud-svc: " + e.getMessage(), e);
            }
        }
    }

    private KafkaProducer<String, byte[]> newProducer(String stream) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "ums-mediation-fraud-" + stream);
        p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalIdPrefix + stream);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, (int) Math.min(Integer.MAX_VALUE, timeout.toMillis()));
        KafkaProducer<String, byte[]> producer = new KafkaProducer<>(p, new StringSerializer(), new ByteArraySerializer());
        producer.initTransactions();
        return producer;
    }

    private KafkaConsumer<String, byte[]> newConsumer(String stream) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, "ums-mediation-fraud-" + stream);
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer());
    }

    /** fraud-svc creates the topics; wait for them (e.g. both started by docker compose). */
    private List<TopicPartition> partitions(KafkaConsumer<String, byte[]> consumer, String topic, long deadline)
            throws IOException {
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
        List<TopicPartition> tps = new ArrayList<>();
        for (PartitionInfo pi : parts) {
            tps.add(new TopicPartition(topic, pi.partition()));
        }
        return tps;
    }

    /** Monotonic: the golden-master harness freezes the wall clock (libfaketime). */
    private static long nowMs() {
        return System.nanoTime() / 1_000_000L;
    }

    private static void sleep(long ms) throws IOException {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted waiting for fraud-svc", e);
        }
    }
}

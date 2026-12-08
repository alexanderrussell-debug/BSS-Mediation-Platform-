package com.meridiantel.bss.ums.svc.dedup;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Predicate;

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

import com.meridiantel.bss.ums.avro.DedupFileEvent;
import com.meridiantel.bss.ums.avro.DedupMarkEvent;
import com.meridiantel.bss.ums.avro.DedupOutcome;
import com.meridiantel.bss.ums.avro.DedupResultEvent;
import com.meridiantel.bss.ums.avro.DedupStatus;
import com.meridiantel.bss.ums.avro.NormalizedRecordEvent;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * What ums-mediation does with ums.dedup.mode=kafka, from the ums-contracts API only: records of
 * a file in one transaction, then per segment enrich (here: a predicate) and mark. Outcomes are
 * reported like {@code DedupAggregationStageTest}: DUP, HELD, REJ &lt;record&gt;, OUT &lt;record&gt;.
 */
final class StageClient implements AutoCloseable {

    record FileOutcome(List<String> outcomes, List<DedupFileEvent> events, List<DedupResultEvent> results) {
    }

    private final KafkaProducer<String, byte[]> producer;
    private final KafkaConsumer<String, byte[]> consumer;
    private final Map<String, List<DedupFileEvent>> files = new HashMap<>();
    private final Map<String, List<DedupResultEvent>> results = new HashMap<>();
    final List<ConsumerRecord<String, byte[]>> raw = new ArrayList<>();

    StageClient(String brokers) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "test-ums-" + UUID.randomUUID());
        producer = new KafkaProducer<>(p, new StringSerializer(), new ByteArraySerializer());
        producer.initTransactions();
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        c.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumer = new KafkaConsumer<>(c, new StringDeserializer(), new ByteArrayDeserializer());
        List<TopicPartition> tps = new ArrayList<>();
        for (String t : List.of(UmsTopics.USAGE_DEDUPED, UmsTopics.USAGE_DEDUP_FILES)) {
            List<PartitionInfo> parts = null;
            long deadline = System.currentTimeMillis() + 30000;
            while ((parts == null || parts.isEmpty()) && System.currentTimeMillis() < deadline) {
                parts = consumer.partitionsFor(t, Duration.ofSeconds(5));
            }
            if (parts == null || parts.isEmpty()) {
                throw new IllegalStateException(t + " not created by dedup-aggregation-svc");
            }
            for (PartitionInfo pi : parts) {
                tps.add(new TopicPartition(t, pi.partition()));
            }
        }
        consumer.assign(tps);
        consumer.seekToEnd(tps);
        tps.forEach(consumer::position);
    }

    /** Sends the records (index = position in the list) and returns the fileId. */
    String send(List<UsageRecord> records) {
        String fileId = UUID.randomUUID().toString();
        String key = UmsTopics.key(records.get(0).getSourceStream(), records.get(0).getSourceFile());
        producer.beginTransaction();
        for (int i = 0; i < records.size(); i++) {
            send(UmsWireCodec.USAGE_NORMALIZED, key, UmsWireCodec.USAGE_NORMALIZED.encode(NormalizedRecordEvent.newBuilder()
                    .setFileId(fileId).setRecordIndex(i).setRecordCount(records.size())
                    .setRecord(UsageRecordMapper.toAvro(records.get(i))).build()));
        }
        producer.commitTransaction();
        return fileId;
    }

    void mark(String fileId, String key, int segment, List<Integer> indexes) {
        producer.beginTransaction();
        send(UmsWireCodec.USAGE_DEDUP_MARKS, key, UmsWireCodec.USAGE_DEDUP_MARKS.encode(DedupMarkEvent.newBuilder()
                .setFileId(fileId).setSegment(segment).setRecordIndexes(indexes).build()));
        producer.commitTransaction();
    }

    FileOutcome process(List<UsageRecord> records, Predicate<UsageRecord> rejected) {
        String key = UmsTopics.key(records.get(0).getSourceStream(), records.get(0).getSourceFile());
        String fileId = send(records);
        String[] out = new String[records.size()];
        List<DedupFileEvent> events = new ArrayList<>();
        List<DedupResultEvent> all = new ArrayList<>();
        int segment = 0;
        List<Integer> marked = List.of();
        List<UsageRecord> markedRecs = List.of();
        while (true) {
            DedupFileEvent fe = await(fileId, segment, Duration.ofSeconds(30));
            events.add(fe);
            for (int j = 0; j < fe.getMarked().size(); j++) {
                out[marked.get(j)] = fe.getMarked().get(j) ? "OUT " + StageContract.describe(markedRecs.get(j)) : "DUP";
            }
            if (fe.getStatus() != DedupStatus.OPEN) {
                if (fe.getStatus() == DedupStatus.FAILED) {
                    throw new IllegalStateException("FAILED: " + fe.getError());
                }
                break;
            }
            List<DedupResultEvent> seg = results(fileId, segment, fe.getResultCount(), Duration.ofSeconds(30));
            all.addAll(seg);
            marked = new ArrayList<>();
            markedRecs = new ArrayList<>();
            for (DedupResultEvent r : seg) {
                if (r.getOutcome() == DedupOutcome.DUPLICATE) {
                    out[r.getRecordIndex()] = "DUP";
                } else if (r.getOutcome() == DedupOutcome.HELD) {
                    out[r.getRecordIndex()] = "HELD";
                } else {
                    UsageRecord u = UsageRecordMapper.fromAvro(r.getRecord());
                    if (rejected.test(u)) {
                        out[r.getRecordIndex()] = "REJ " + StageContract.describe(u);
                    } else {
                        marked.add(r.getRecordIndex());
                        markedRecs.add(u);
                    }
                }
            }
            mark(fileId, key, segment, marked);
            segment++;
        }
        return new FileOutcome(List.of(out), events, all);
    }

    DedupFileEvent await(String fileId, int segment, Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            for (DedupFileEvent e : files.getOrDefault(fileId, List.of())) {
                if (e.getSegment() == segment || e.getStatus() == DedupStatus.FAILED) {
                    return e;
                }
            }
            poll();
        }
        throw new IllegalStateException("no usage.dedup.files event for " + fileId + " segment " + segment);
    }

    List<DedupResultEvent> results(String fileId, int segment, int count, Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            List<DedupResultEvent> l = new ArrayList<>();
            for (DedupResultEvent r : results.getOrDefault(fileId, List.of())) {
                if (r.getSegment() == segment) {
                    l.add(r);
                }
            }
            if (l.size() >= count) {
                return l;
            }
            poll();
        }
        throw new IllegalStateException("missing usage.deduped results of " + fileId + " segment " + segment);
    }

    void poll() {
        for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(100))) {
            raw.add(r);
            if (UmsTopics.USAGE_DEDUP_FILES.equals(r.topic())) {
                DedupFileEvent e = UmsWireCodec.USAGE_DEDUP_FILES.decode(r.value());
                files.computeIfAbsent(e.getFileId(), k -> new ArrayList<>()).add(e);
            } else {
                DedupResultEvent e = UmsWireCodec.USAGE_DEDUPED.decode(r.value());
                results.computeIfAbsent(e.getFileId(), k -> new ArrayList<>()).add(e);
            }
        }
    }

    private void send(UmsWireCodec<?> codec, String key, byte[] value) {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(codec.topic(), key, value);
        r.headers().add(UmsTopics.HEADER_SCHEMA, codec.schemaHeader().getBytes(StandardCharsets.US_ASCII));
        producer.send(r);
    }

    @Override
    public void close() {
        producer.close();
        consumer.close();
    }
}

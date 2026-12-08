package com.meridiantel.bss.ums.svc.enrichment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.meridiantel.bss.ums.avro.EnrichRequestEvent;
import com.meridiantel.bss.ums.avro.EnrichStatus;
import com.meridiantel.bss.ums.avro.EnrichedBatchEvent;
import com.meridiantel.bss.ums.avro.EnrichedRecordEvent;
import com.meridiantel.bss.ums.avro.UsageRecordData;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;
import com.meridiantel.bss.ums.contract.EnrichmentMapper;
import com.meridiantel.bss.ums.contract.SchemaVersions;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.RejectException;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UmsConstants;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.decode.DecoderFactory;
import com.meridiantel.bss.ums.process.RecordEnricher;
import com.meridiantel.bss.ums.reference.RatingZoneTable;
import com.meridiantel.bss.ums.reference.RoamingPartnerTable;
import com.meridiantel.bss.ums.reference.SubscriberCache;
import com.meridiantel.bss.ums.util.MsisdnUtil;

/**
 * Producer-side contract of enrichment-svc, against an embedded broker: every golden-master input
 * record sent to the running service on usage.enrich comes back on usage.enriched / usage.rejected
 * (R10 / R20) exactly as the in-process RecordEnricher (ums-mediation with ums.enrich.mode=local,
 * same refdata and ums.tariff.* hours) enriches it, followed by its usage.enriched.batches event.
 */
@SpringBootTest
@EmbeddedKafka(partitions = 3, brokerProperties = {
        "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1",
        "offsets.topic.replication.factor=1", "group.initial.rebalance.delay.ms=0" })
public class EnrichmentServiceContractTest {

    static final File GOLDEN_INPUT = new File("../ums-mediation/golden-master/golden/input");
    static final File UMS_PROPERTIES = new File("../ums-mediation/src/main/resources/ums.properties");
    static final String REFDATA = "../ums-mediation/refdata/";

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("enrichment.ref.subscribers", () -> REFDATA + "subscribers.csv");
        r.add("enrichment.ref.rating-zones", () -> REFDATA + "rating_zones.csv");
        r.add("enrichment.ref.roaming-partners", () -> REFDATA + "roaming_partners.csv");
        r.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers"));
    }

    @Autowired
    EmbeddedKafkaBroker broker;

    @Autowired
    EnrichmentProperties props;

    private KafkaConsumer<String, byte[]> consumer;
    private KafkaProducer<String, byte[]> producer;

    @BeforeEach
    public void subscribeAtEnd() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumer = new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer());
        List<TopicPartition> tps = new ArrayList<>();
        for (String t : List.of(UmsTopics.USAGE_ENRICH, UmsTopics.USAGE_ENRICHED, UmsTopics.USAGE_REJECTED,
                UmsTopics.USAGE_ENRICHED_BATCHES)) {
            List<PartitionInfo> parts = null;
            long deadline = System.currentTimeMillis() + 30000;
            while ((parts == null || parts.isEmpty()) && System.currentTimeMillis() < deadline) {
                parts = consumer.partitionsFor(t, Duration.ofSeconds(5));
            }
            assertNotNull(parts, t + " not created by enrichment-svc");
            assertEquals(3, parts.size(), t + " partitions");
            if (!t.equals(UmsTopics.USAGE_ENRICH)) {
                for (PartitionInfo pi : parts) {
                    tps.add(new TopicPartition(t, pi.partition()));
                }
            }
        }
        consumer.assign(tps);
        consumer.seekToEnd(tps);
        tps.forEach(consumer::position);

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        pp.put(ProducerConfig.ACKS_CONFIG, "all");
        producer = new KafkaProducer<>(pp, new StringSerializer(), new ByteArraySerializer());
    }

    @AfterEach
    public void close() {
        consumer.close();
        producer.close();
    }

    @Test
    public void goldenInputEnrichesExactlyLikeTheInProcessEnricher() throws Exception {
        Properties ums = umsProperties();
        assertEquals(Integer.parseInt(ums.getProperty("ums.tariff.peakStart")), props.tariff().peakStart(),
                "enrichment.tariff.peak-start must match ums.tariff.peakStart");
        assertEquals(Integer.parseInt(ums.getProperty("ums.tariff.peakEnd")), props.tariff().peakEnd(),
                "enrichment.tariff.peak-end must match ums.tariff.peakEnd");
        RecordEnricher local = localEnricher(ums);

        Map<String, EnrichRequestEvent> sent = new HashMap<>();
        File[] streams = GOLDEN_INPUT.listFiles(File::isDirectory);
        assertNotNull(streams, "golden input missing: " + GOLDEN_INPUT.getAbsolutePath());
        for (File streamDir : streams) {
            StreamConfig cfg = streamConfig(ums, streamDir.getName());
            for (File f : streamDir.listFiles()) {
                @SuppressWarnings("unchecked")
                List<UsageRecord> decoded = new DecoderFactory().getDecoder(cfg.getType()).decode(f, cfg);
                List<UsageRecordData> records = new ArrayList<>();
                for (UsageRecord u : decoded) {
                    if (u.getExtra().get("DECODE_ERROR") == null && normalise(u, cfg)) {
                        records.add(UsageRecordMapper.toAvro(u));
                    }
                }
                EnrichRequestEvent req = request(cfg, f.getName(), records);
                send(req);
                sent.put(req.getBatchId(), req);
            }
        }
        assertEquals(5, sent.size(), "golden input files");

        Received got = receive(sent.size());
        Map<String, Integer> rejectCodes = new TreeMap<>();
        for (EnrichRequestEvent req : sent.values()) {
            String id = req.getBatchId();
            EnrichedBatchEvent done = got.batches.get(id);
            assertNotNull(done, "no usage.enriched.batches event for " + req.getSourceFile());
            assertEquals(EnrichStatus.ENRICHED, done.getStatus(), req.getSourceFile() + ": " + done.getError());
            assertEquals(req.getSourceStream(), done.getSourceStream());
            assertEquals(req.getSourceFile(), done.getSourceFile());
            int n = req.getRecords().size();
            TreeMap<Integer, EnrichedRecordEvent> enriched = new TreeMap<>();
            TreeMap<Integer, UsageRejectedEvent> rejected = new TreeMap<>();
            for (EnrichedRecordEvent e : got.enriched.getOrDefault(id, List.of())) {
                assertEquals(n, e.getBatchRecordCount());
                assertNull(enriched.put(e.getRecordIndex(), e), "duplicate index " + e.getRecordIndex());
            }
            for (UsageRejectedEvent e : got.rejected.getOrDefault(id, List.of())) {
                assertEquals(n, e.getFileRecordCount());
                assertNull(rejected.put(e.getRecordIndex(), e), "duplicate index " + e.getRecordIndex());
                assertNull(enriched.get(e.getRecordIndex()), "index both enriched and rejected");
            }
            assertEquals(enriched.size(), done.getRecordCount(), req.getSourceFile() + " recordCount");
            assertEquals(rejected.size(), done.getRejectedCount(), req.getSourceFile() + " rejectedCount");
            assertEquals(n, enriched.size() + rejected.size(), req.getSourceFile() + " records");

            StreamConfig cfg = new StreamConfig();
            cfg.setName(req.getSourceStream());
            cfg.setTimezone(req.getTimezone());
            for (int i = 0; i < n; i++) {
                UsageRecord expected = UsageRecordMapper.fromAvro(req.getRecords().get(i));
                String where = req.getSourceFile() + " record " + i;
                try {
                    local.enrich(expected, cfg);
                    EnrichedRecordEvent e = enriched.get(i);
                    assertNotNull(e, where + " not enriched: " + rejected.get(i));
                    assertEquals(req.getRecords().get(i), e.getRecord(), where + " record changed");
                    assertEquals(EnrichmentMapper.toAvro(expected), e.getEnrichment(), where);
                } catch (RejectException re) {
                    UsageRejectedEvent e = rejected.get(i);
                    assertNotNull(e, where + " not rejected " + re.getReasonCode());
                    assertEquals(re.getReasonCode(), e.getReasonCode(), where);
                    assertEquals(re.getMessage(), e.getReason(), where);
                    assertEquals(req.getRecords().get(i), e.getRecord(), where + " record changed");
                    rejectCodes.merge(re.getReasonCode(), 1, Integer::sum);
                }
            }
        }
        assertTrue(rejectCodes.containsKey(UmsConstants.R_SUB_NOT_FOUND)
                && rejectCodes.containsKey(UmsConstants.R_NO_ZONE), "golden input exercises R10 and R20: " + rejectCodes);
        for (ConsumerRecord<String, byte[]> r : got.all) {
            EnrichRequestEvent req = sent.get(batchOf(r));
            assertEquals(UmsTopics.key(req.getSourceStream(), req.getSourceFile()), r.key(), "key");
            Header h = r.headers().lastHeader(UmsTopics.HEADER_SCHEMA);
            assertNotNull(h, "schema header");
            assertEquals(SchemaVersions.header(r.topic()), new String(h.value(), StandardCharsets.US_ASCII));
        }
    }

    /** An unexpected error stops the batch, as it stops the file in ums-mediation: no records, FAILED. */
    @Test
    public void unexpectedErrorIsAFailedBatchWithNoRecords() throws Exception {
        UsageRecord ok = new UsageRecord();
        ok.setSourceStream("PGW_SG");
        ok.setSourceFile("PGW_X.csv");
        ok.setRecordType(UmsConstants.RT_DATA);
        ok.setServedMsisdn("6591000001");
        ok.setStartTime(new java.util.Date(1749895200000L));
        UsageRecord broken = new UsageRecord();
        broken.setSourceStream("PGW_SG");
        broken.setSourceFile("PGW_X.csv");
        broken.setRecordType(UmsConstants.RT_DATA);
        broken.setServedMsisdn("6591000001"); // known subscriber, so it gets to the tariff band: no start time
        StreamConfig cfg = new StreamConfig();
        cfg.setName("PGW_SG");
        cfg.setTimezone("Asia/Singapore");
        EnrichRequestEvent req = request(cfg, "PGW_X.csv",
                List.of(UsageRecordMapper.toAvro(ok), UsageRecordMapper.toAvro(broken)));
        send(req);

        Received got = receive(1);
        EnrichedBatchEvent done = got.batches.get(req.getBatchId());
        assertEquals(EnrichStatus.FAILED, done.getStatus());
        assertNotNull(done.getError());
        assertEquals(0, done.getRecordCount() + done.getRejectedCount());
        assertTrue(got.enriched.isEmpty() && got.rejected.isEmpty());
    }

    /** A value that is not a usage.enrich event is logged and skipped; the next batch is still answered. */
    @Test
    public void unreadableRequestIsSkipped() throws Exception {
        producer.send(new ProducerRecord<>(UmsTopics.USAGE_ENRICH, "X/y", new byte[] {1, 2, 3})).get();
        StreamConfig cfg = new StreamConfig();
        cfg.setName("SMSC_SG");
        cfg.setTimezone("Asia/Singapore");
        EnrichRequestEvent req = request(cfg, "SMSC_X.txt", List.of());
        send(req);
        Received got = receive(1);
        assertEquals(EnrichStatus.ENRICHED, got.batches.get(req.getBatchId()).getStatus());
        assertEquals(0, got.batches.get(req.getBatchId()).getRecordCount());
    }

    static Properties umsProperties() throws Exception {
        Properties ums = new Properties();
        try (InputStream in = new FileInputStream(UMS_PROPERTIES)) {
            ums.load(in);
        }
        return ums;
    }

    static StreamConfig streamConfig(Properties ums, String name) {
        StreamConfig cfg = new StreamConfig();
        cfg.setName(name);
        cfg.setType(ums.getProperty("stream." + name + ".type"));
        cfg.setTimezone(ums.getProperty("stream." + name + ".timezone"));
        cfg.setCountry(ums.getProperty("stream." + name + ".country"));
        return cfg;
    }

    static RecordEnricher localEnricher(Properties ums) throws Exception {
        SubscriberCache subs = new SubscriberCache();
        subs.setFile(REFDATA + "subscribers.csv");
        subs.load();
        RatingZoneTable zones = new RatingZoneTable();
        zones.setFile(REFDATA + "rating_zones.csv");
        zones.load();
        RoamingPartnerTable partners = new RoamingPartnerTable();
        partners.setFile(REFDATA + "roaming_partners.csv");
        partners.load();
        RecordEnricher e = new RecordEnricher();
        e.setSubscriberCache(subs);
        e.setRatingZoneTable(zones);
        e.setRoamingPartnerTable(partners);
        e.setPeakStartHour(Integer.parseInt(ums.getProperty("ums.tariff.peakStart")));
        e.setPeakEndHour(Integer.parseInt(ums.getProperty("ums.tariff.peakEnd")));
        return e;
    }

    /** What ums-mediation's RecordNormalizer does before enrichment (R03 records are dropped here). */
    static boolean normalise(UsageRecord u, StreamConfig cfg) {
        String served = MsisdnUtil.normalize(u.getServedMsisdn(), u.isServedInternational(), cfg.getCountry());
        if (served == null) {
            return false;
        }
        u.setServedMsisdn(served);
        if (u.getOtherParty() != null) {
            String other = MsisdnUtil.normalize(u.getOtherParty(), u.isOtherInternational(), cfg.getCountry());
            if (other != null) {
                u.setOtherParty(other);
            }
        }
        return true;
    }

    static EnrichRequestEvent request(StreamConfig cfg, String file, List<UsageRecordData> records) {
        return EnrichRequestEvent.newBuilder().setBatchId(UUID.randomUUID().toString())
                .setSourceStream(cfg.getName()).setSourceFile(file).setTimezone(cfg.getTimezone())
                .setRecords(records).build();
    }

    private void send(EnrichRequestEvent req) throws Exception {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(UmsTopics.USAGE_ENRICH,
                UmsTopics.key(req.getSourceStream(), req.getSourceFile()), UmsWireCodec.USAGE_ENRICH.encode(req));
        r.headers().add(UmsTopics.HEADER_SCHEMA, UmsWireCodec.USAGE_ENRICH.schemaHeader().getBytes(StandardCharsets.US_ASCII));
        producer.send(r).get();
    }

    private static String batchOf(ConsumerRecord<String, byte[]> r) {
        return switch (r.topic()) {
            case UmsTopics.USAGE_ENRICHED -> UmsWireCodec.USAGE_ENRICHED.decode(r.value()).getBatchId();
            case UmsTopics.USAGE_REJECTED -> UmsWireCodec.USAGE_REJECTED.decode(r.value()).getHandoffId();
            default -> UmsWireCodec.USAGE_ENRICHED_BATCHES.decode(r.value()).getBatchId();
        };
    }

    static final class Received {
        final Map<String, List<EnrichedRecordEvent>> enriched = new HashMap<>();
        final Map<String, List<UsageRejectedEvent>> rejected = new HashMap<>();
        final Map<String, EnrichedBatchEvent> batches = new HashMap<>();
        final List<ConsumerRecord<String, byte[]>> all = new ArrayList<>();

        boolean complete(int batchEvents) {
            if (batches.size() < batchEvents) return false;
            for (EnrichedBatchEvent b : batches.values()) {
                int n = enriched.getOrDefault(b.getBatchId(), List.of()).size()
                        + rejected.getOrDefault(b.getBatchId(), List.of()).size();
                if (n < b.getRecordCount() + b.getRejectedCount()) return false;
            }
            return true;
        }
    }

    private Received receive(int batchEvents) {
        Received got = new Received();
        long deadline = System.currentTimeMillis() + 60000;
        while (!got.complete(batchEvents) && System.currentTimeMillis() < deadline) {
            for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
                got.all.add(r);
                switch (r.topic()) {
                    case UmsTopics.USAGE_ENRICHED -> {
                        EnrichedRecordEvent e = UmsWireCodec.USAGE_ENRICHED.decode(r.value());
                        got.enriched.computeIfAbsent(e.getBatchId(), k -> new ArrayList<>()).add(e);
                    }
                    case UmsTopics.USAGE_REJECTED -> {
                        UsageRejectedEvent e = UmsWireCodec.USAGE_REJECTED.decode(r.value());
                        got.rejected.computeIfAbsent(e.getHandoffId(), k -> new ArrayList<>()).add(e);
                    }
                    default -> {
                        EnrichedBatchEvent e = UmsWireCodec.USAGE_ENRICHED_BATCHES.decode(r.value());
                        got.batches.put(e.getBatchId(), e);
                    }
                }
            }
        }
        assertEquals(batchEvents, got.batches.size(), "usage.enriched.batches events within 60s");
        assertTrue(got.complete(batchEvents), "records of every batch within 60s");
        for (int i = 0; i < 3; i++) {
            for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(100))) {
                throw new AssertionError("unexpected message after the last batch: " + r);
            }
        }
        return got;
    }
}

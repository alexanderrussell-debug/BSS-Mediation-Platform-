package com.meridiantel.bss.ums.enrichsvc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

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
import com.meridiantel.bss.ums.core.UmsConstants;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.decode.DecoderFactory;
import com.meridiantel.bss.ums.process.RecordEnricher;
import com.meridiantel.bss.ums.process.RecordNormalizer;
import com.meridiantel.bss.ums.reference.RatingZoneTable;
import com.meridiantel.bss.ums.reference.RoamingPartnerTable;
import com.meridiantel.bss.ums.reference.SubscriberCache;

/**
 * Consumer-side contract of ums.enrich.mode=kafka. A stub enrichment-svc built only from the
 * ums-contracts API (Avro events, one transaction per batch, replies in reverse order) answers
 * usage.enrich with the in-process RecordEnricher; KafkaRecordEnricher must give every golden-master
 * input record exactly the outcome the local enricher gives it - same enrichment fields, same R10 /
 * R20 code and text - also with all four streams enriching concurrently. enrichment-svc's
 * EnrichmentServiceContractTest checks the producer side against the same contract.
 */
public class KafkaRecordEnricherContractTest {

    static final File GOLDEN_INPUT = new File("golden-master/golden/input");
    static final String[][] STREAMS = {
        {"MSC_SG", "MSC_BER", "Asia/Singapore", "SG"},
        {"MSC_ID", "MSC_BER", "Asia/Jakarta", "ID"},
        {"PGW_SG", "PGW_CSV", "Asia/Singapore", "SG"},
        {"SMSC_SG", "SMSC_PIPE", "Asia/Singapore", "SG"},
    };
    /** stub-enrichment-svc fails batches of this stream */
    static final String FAIL_STREAM = "FAIL_ME";

    static EmbeddedKafkaBroker broker;
    static RecordEnricher local;
    static Thread stub;
    static final AtomicBoolean running = new AtomicBoolean(true);
    /** when set, the stub reads but does not answer (enrichment-svc down) */
    static volatile boolean stubPaused;

    @BeforeAll
    public static void start() throws Exception {
        broker = new EmbeddedKafkaKraftBroker(1, 3)
                .brokerProperties(Map.of("transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1", "offsets.topic.replication.factor", "1"));
        broker.afterPropertiesSet();
        try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", broker.getBrokersAsString()))) {
            admin.createTopics(List.of(new NewTopic(UmsTopics.USAGE_ENRICH, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_ENRICHED, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_REJECTED, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_ENRICHED_BATCHES, 3, (short) 1))).all().get();
        }
        local = localEnricher();
        stub = new Thread(KafkaRecordEnricherContractTest::stubEnrichmentSvc, "stub-enrichment-svc");
        stub.setDaemon(true);
        stub.start();
    }

    @AfterAll
    public static void stop() throws Exception {
        running.set(false);
        stub.join(5000);
        broker.destroy();
    }

    static RecordEnricher localEnricher() throws Exception {
        SubscriberCache subs = new SubscriberCache();
        subs.setFile("refdata/subscribers.csv");
        subs.load();
        RatingZoneTable zones = new RatingZoneTable();
        zones.setFile("refdata/rating_zones.csv");
        zones.load();
        RoamingPartnerTable partners = new RoamingPartnerTable();
        partners.setFile("refdata/roaming_partners.csv");
        partners.load();
        RecordEnricher e = new RecordEnricher();
        e.setSubscriberCache(subs);
        e.setRatingZoneTable(zones);
        e.setRoamingPartnerTable(partners);
        return e;
    }

    static StreamConfig cfg(String[] s) {
        StreamConfig c = new StreamConfig();
        c.setName(s[0]);
        c.setType(s[1]);
        c.setTimezone(s[2]);
        c.setCountry(s[3]);
        return c;
    }

    /**
     * What reaches enrichment in StreamProcessor: decoded, validated and normalised records. The
     * validator's 90-day window is left out: the golden input dates from 2025-06 and only the
     * golden-master harness freezes the clock.
     */
    static List<UsageRecord> enrichInput(String[] s) throws Exception {
        StreamConfig cfg = cfg(s);
        List<UsageRecord> out = new ArrayList<>();
        File[] files = new File(GOLDEN_INPUT, s[0]).listFiles();
        java.util.Arrays.sort(files);
        for (File f : files) {
            for (Object o : new DecoderFactory().getDecoder(cfg.getType()).decode(f, cfg)) {
                UsageRecord u = (UsageRecord) o;
                if (u.getExtra().get("DECODE_ERROR") != null || u.getRecordType() == null
                        || u.getServedMsisdn() == null || u.getStartTime() == null) {
                    continue;
                }
                try {
                    new RecordNormalizer().normalize(u, cfg);
                    out.add(u);
                } catch (RejectException e) {
                    // R03: rejected before enrichment
                }
            }
        }
        return out;
    }

    /** "R10|text" or the enrichment fields, as the given enricher leaves the record. */
    static String outcome(RecordEnricher enricher, UsageRecord u, StreamConfig cfg) {
        try {
            enricher.enrich(u, cfg);
            return EnrichmentMapper.toAvro(u).toString() + " " + UsageRecordMapper.toAvro(u);
        } catch (RejectException e) {
            return e.getReasonCode() + "|" + e.getMessage();
        }
    }

    @Test
    public void goldenInputEnrichesLikeTheInProcessEnricherAcrossConcurrentStreams() throws Exception {
        Map<String, Integer> codes = Collections.synchronizedMap(new TreeMap<>());
        try (KafkaRecordEnricher kafka = new KafkaRecordEnricher(broker.getBrokersAsString(), Duration.ofSeconds(60))) {
            ExecutorService pool = Executors.newFixedThreadPool(STREAMS.length);
            List<Future<Integer>> results = new ArrayList<>();
            for (String[] s : STREAMS) {
                results.add(pool.submit(() -> {
                    StreamConfig cfg = cfg(s);
                    List<UsageRecord> expected = enrichInput(s);
                    List<UsageRecord> actual = enrichInput(s);
                    for (int i = 0; i < expected.size(); i++) {
                        String e = outcome(local, expected.get(i), cfg);
                        String a = outcome(kafka, actual.get(i), cfg);
                        assertEquals(e, a, s[0] + " #" + i);
                        assertEquals(expected.get(i).toString(), actual.get(i).toString(), s[0] + " #" + i);
                        if (e.startsWith("R")) codes.merge(e.substring(0, 3), 1, Integer::sum);
                    }
                    return expected.size();
                }));
            }
            int records = 0;
            for (Future<Integer> f : results) {
                records += f.get();
            }
            pool.shutdown();
            assertEquals(39, records, "golden input records that reach enrichment");
        }
        assertEquals(Map.of(UmsConstants.R_SUB_NOT_FOUND, 1), codes, "golden enrich rejects");
    }

    @Test
    public void noRatingZoneIsTheSameR20() throws Exception {
        int r20 = 0;
        try (KafkaRecordEnricher kafka = new KafkaRecordEnricher(broker.getBrokersAsString(), Duration.ofSeconds(60))) {
            StreamConfig cfg = cfg(STREAMS[0]);
            List<UsageRecord> expected = enrichInput(STREAMS[0]);
            List<UsageRecord> actual = enrichInput(STREAMS[0]);
            for (int i = 0; i < expected.size(); i++) {
                expected.get(i).setOtherParty("0000000000");
                actual.get(i).setOtherParty("0000000000");
                String e = outcome(local, expected.get(i), cfg);
                assertEquals(e, outcome(kafka, actual.get(i), cfg), "MSC_SG #" + i);
                if (e.startsWith(UmsConstants.R_NO_ZONE + "|")) r20++;
            }
        }
        assertTrue(r20 > 0, "no R20 produced");
    }

    @Test
    public void failedBatchIsAnUncheckedErrorWithTheServiceMessage() {
        UsageRecord u = new UsageRecord();
        u.setSourceStream(FAIL_STREAM);
        u.setSourceFile("X.csv");
        StreamConfig cfg = cfg(STREAMS[2]);
        try (KafkaRecordEnricher kafka = new KafkaRecordEnricher(broker.getBrokersAsString(), Duration.ofSeconds(60))) {
            IllegalStateException e = assertThrows(IllegalStateException.class, () -> kafka.enrich(u, cfg));
            assertEquals("stub: cannot enrich X.csv", e.getMessage());
            assertEquals(null, u.getZone());
        }
    }

    @Test
    public void timeoutIsAnUncheckedErrorAndTheLateReplyIsIgnored() throws Exception {
        StreamConfig cfg = cfg(STREAMS[3]);
        List<UsageRecord> records = enrichInput(STREAMS[3]);
        try (KafkaRecordEnricher kafka = new KafkaRecordEnricher(broker.getBrokersAsString(), Duration.ofSeconds(3))) {
            stubPaused = true;
            try {
                IllegalStateException e = assertThrows(IllegalStateException.class,
                        () -> kafka.enrich(records.get(0), cfg));
                assertTrue(e.getMessage().startsWith("enrichment-svc did not enrich SMSC_SG/"), e.getMessage());
            } finally {
                stubPaused = false;
            }
            // the next record gets its own reply, not the late one
            UsageRecord expected = enrichInput(STREAMS[3]).get(1);
            assertEquals(outcome(local, expected, cfg), outcome(kafka, records.get(1), cfg));
        }
    }

    @Test
    public void topicsMissingIsAnUncheckedError() {
        try (KafkaRecordEnricher kafka = new KafkaRecordEnricher("localhost:1", Duration.ofSeconds(2))) {
            UsageRecord u = new UsageRecord();
            u.setSourceStream("SMSC_SG");
            u.setSourceFile("X.txt");
            IllegalStateException e = assertThrows(IllegalStateException.class, () -> kafka.enrich(u, cfg(STREAMS[3])));
            assertTrue(e.getMessage().startsWith("Kafka topic usage.enrich not available"), e.getMessage());
        }
    }

    /** Minimal enrichment-svc: contract API only (see enrichment-svc EnrichRequestListener). */
    private static void stubEnrichmentSvc() {
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "stub-enrichment-svc");
        cp.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        pp.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "stub-enrichment-" + UUID.randomUUID());
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(cp, new StringDeserializer(), new ByteArrayDeserializer());
                KafkaProducer<String, byte[]> producer = new KafkaProducer<>(pp, new StringSerializer(), new ByteArraySerializer())) {
            producer.initTransactions();
            consumer.subscribe(List.of(UmsTopics.USAGE_ENRICH));
            while (running.get()) {
                for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(100))) {
                    if (!stubPaused) {
                        answer(producer, r.key(), UmsWireCodec.USAGE_ENRICH.decode(r.value()));
                    }
                }
            }
        } catch (Exception e) {
            if (running.get()) throw new IllegalStateException(e);
        }
    }

    private static void answer(KafkaProducer<String, byte[]> producer, String key, EnrichRequestEvent req) {
        StreamConfig cfg = new StreamConfig();
        cfg.setName(req.getSourceStream());
        cfg.setTimezone(req.getTimezone());
        int n = req.getRecords().size();
        producer.beginTransaction();
        int enriched = 0, rejected = 0;
        String error = FAIL_STREAM.equals(req.getSourceStream()) ? "stub: cannot enrich " + req.getSourceFile() : null;
        // reverse order on purpose: the consumer must match replies by batch id and recordIndex
        for (int i = n - 1; i >= 0 && error == null; i--) {
            UsageRecord u = UsageRecordMapper.fromAvro(req.getRecords().get(i));
            try {
                local.enrich(u, cfg);
                send(producer, UmsWireCodec.USAGE_ENRICHED, key, UmsWireCodec.USAGE_ENRICHED.encode(
                        EnrichedRecordEvent.newBuilder().setBatchId(req.getBatchId()).setRecordIndex(i)
                                .setBatchRecordCount(n).setRecord(req.getRecords().get(i))
                                .setEnrichment(EnrichmentMapper.toAvro(u)).build()));
                enriched++;
            } catch (RejectException e) {
                send(producer, UmsWireCodec.USAGE_REJECTED, key, UmsWireCodec.USAGE_REJECTED.encode(
                        UsageRejectedEvent.newBuilder().setHandoffId(req.getBatchId()).setRecordIndex(i)
                                .setFileRecordCount(n).setReasonCode(e.getReasonCode()).setReason(e.getMessage())
                                .setRecord(req.getRecords().get(i)).build()));
                rejected++;
            }
        }
        send(producer, UmsWireCodec.USAGE_ENRICHED_BATCHES, key, UmsWireCodec.USAGE_ENRICHED_BATCHES.encode(
                EnrichedBatchEvent.newBuilder().setBatchId(req.getBatchId()).setSourceStream(req.getSourceStream())
                        .setSourceFile(req.getSourceFile())
                        .setStatus(error == null ? EnrichStatus.ENRICHED : EnrichStatus.FAILED).setError(error)
                        .setRecordCount(enriched).setRejectedCount(rejected).build()));
        producer.commitTransaction();
    }

    private static void send(KafkaProducer<String, byte[]> producer, UmsWireCodec<?> codec, String key, byte[] value) {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(codec.topic(), key, value);
        r.headers().add(UmsTopics.HEADER_SCHEMA, codec.schemaHeader().getBytes(StandardCharsets.US_ASCII));
        assertNotNull(producer.send(r));
    }
}

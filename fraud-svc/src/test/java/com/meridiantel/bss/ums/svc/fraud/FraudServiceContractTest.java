package com.meridiantel.bss.ums.svc.fraud;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.UUID;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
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

import com.meridiantel.bss.ums.avro.FraudFileEvent;
import com.meridiantel.bss.ums.avro.FraudVerdictEvent;
import com.meridiantel.bss.ums.avro.ScreeningStatus;
import com.meridiantel.bss.ums.contract.FraudCandidateMapper;
import com.meridiantel.bss.ums.contract.SchemaVersions;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.FmsFeedRecord;
import com.meridiantel.bss.ums.process.FraudRule;

/**
 * Producer-side contract of fraud-svc, against an embedded broker. The candidates are the records
 * that reached the fraud stage in the golden-master run: every DWH feed line (UMS writes each
 * screened record to the DWH feed right after the fraud check, in the same order). Published like
 * UMS does with ums.fraud.mode=kafka (one transaction per file), they must come back on usage.fraud
 * with exactly the in-process FraudRule verdicts, the FMS lines of each file must be the golden
 * FMS_* feed of that file, and each file must end with a SCREENED event on usage.fraud.files. A
 * candidate that cannot be decoded must fail its file at once (FAILED, same transaction).
 */
@SpringBootTest
@EmbeddedKafka(partitions = 3, brokerProperties = {
        "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1",
        "offsets.topic.replication.factor=1" })
public class FraudServiceContractTest {

    static final File GOLDEN_OUTPUT = new File("../ums-mediation/golden-master/golden/output");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers"));
    }

    @Autowired
    EmbeddedKafkaBroker broker;

    private KafkaConsumer<String, byte[]> consumer;
    private KafkaProducer<String, byte[]> producer;

    @BeforeEach
    public void setUp() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumer = new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer());
        List<TopicPartition> tps = new ArrayList<>();
        for (String t : List.of(UmsTopics.USAGE_FRAUD_CANDIDATES, UmsTopics.USAGE_FRAUD, UmsTopics.USAGE_FRAUD_FILES)) {
            List<PartitionInfo> parts = null;
            long deadline = System.currentTimeMillis() + 30000;
            while ((parts == null || parts.isEmpty()) && System.currentTimeMillis() < deadline) {
                parts = consumer.partitionsFor(t, Duration.ofSeconds(5));
            }
            assertNotNull(parts, t + " not created by fraud-svc");
            assertEquals(3, parts.size(), t + " partitions");
            if (!t.equals(UmsTopics.USAGE_FRAUD_CANDIDATES)) {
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
        pp.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "fraud-contract-test-" + UUID.randomUUID());
        producer = new KafkaProducer<>(pp, new StringSerializer(), new ByteArraySerializer());
        producer.initTransactions();
    }

    @AfterEach
    public void close() {
        consumer.close();
        producer.close();
    }

    @Test
    public void goldenFraudStageInputScreensExactlyLikeTheInProcessFraudRule() throws Exception {
        File[] dwh = new File(GOLDEN_OUTPUT, "dwh").listFiles();
        assertNotNull(dwh, "golden output missing: " + GOLDEN_OUTPUT.getAbsolutePath());
        Arrays.sort(dwh);
        Map<String, List<UsageRecord>> screenings = new HashMap<>();
        Map<String, File> fmsOf = new HashMap<>();
        int candidates = 0;
        for (File f : dwh) {
            List<UsageRecord> records = candidatesFromDwh(f);
            String id = UUID.randomUUID().toString();
            publish(id, records);
            screenings.put(id, records);
            fmsOf.put(id, new File(GOLDEN_OUTPUT, "fraud/" + f.getName().replaceFirst("^DWH_", "FMS_").replaceFirst("\\.csv$", ".txt")));
            candidates += records.size();
        }
        assertEquals(5, screenings.size(), "golden DWH files");

        Map<String, TreeMap<Integer, FraudVerdictEvent>> got = receive(candidates, screenings.size());
        FraudRule inProcess = new FraudRule();
        int suspicious = 0;
        for (Map.Entry<String, List<UsageRecord>> e : screenings.entrySet()) {
            List<UsageRecord> records = e.getValue();
            TreeMap<Integer, FraudVerdictEvent> verdicts = got.get(e.getKey());
            assertNotNull(verdicts, "no verdicts for " + fmsOf.get(e.getKey()));
            assertEquals(records.size(), verdicts.size(), fmsOf.get(e.getKey()) + " verdicts");
            List<String> fms = new ArrayList<>();
            for (int i = 0; i < records.size(); i++) {
                UsageRecord u = records.get(i);
                FraudVerdictEvent v = verdicts.get(i);
                assertNotNull(v, "verdict " + i);
                assertEquals(records.size(), v.getFileRecordCount());
                assertEquals(u.getSourceStream(), v.getSourceStream());
                assertEquals(u.getSourceFile(), v.getSourceFile());
                assertEquals(inProcess.isSuspicious(u), v.getSuspicious(), u + " verdict");
                if (v.getSuspicious()) {
                    assertEquals(FmsFeedRecord.format(u), v.getFmsRecord());
                    fms.add(v.getFmsRecord());
                    suspicious++;
                } else {
                    assertNull(v.getFmsRecord());
                }
            }
            FraudFileEvent end = files.get(e.getKey());
            assertNotNull(end, "no usage.fraud.files event for " + fmsOf.get(e.getKey()));
            assertEquals(ScreeningStatus.SCREENED, end.getStatus());
            assertNull(end.getError());
            assertEquals(records.size(), end.getFileRecordCount());
            assertEquals(records.get(0).getSourceFile(), end.getSourceFile());
            File golden = fmsOf.get(e.getKey());
            List<String> expected = golden.isFile() ? Files.readAllLines(golden.toPath(), StandardCharsets.ISO_8859_1) : List.of();
            assertEquals(expected, fms, golden.getName());
        }
        // golden FMS feeds: MSC_SG (2 records) and PGW_SG first file (1 record)
        assertEquals(3, suspicious, "suspicious records in the golden run");
        assertCommitted(UmsTopics.USAGE_FRAUD_CANDIDATES);
    }

    @Test
    public void undecodableCandidateFailsItsFileInTheSameTransaction() throws Exception {
        List<UsageRecord> bad = List.of(record("bad.ber", 601), record("bad.ber", 602), record("bad.ber", 603));
        String badId = UUID.randomUUID().toString();
        publish(badId, bad, 1);
        String goodId = UUID.randomUUID().toString();
        UsageRecord u = record("after-bad.ber", 601);
        publish(goodId, List.of(u), -1);

        // the bad file: the verdict before the undecodable candidate, then FAILED, nothing after it
        Map<String, TreeMap<Integer, FraudVerdictEvent>> got = receive(2, 2);
        assertEquals(List.of(0), new ArrayList<>(got.get(badId).keySet()), "bad.ber verdicts");
        FraudFileEvent failed = files.get(badId);
        assertEquals(ScreeningStatus.FAILED, failed.getStatus());
        assertEquals("MSC_SG", failed.getSourceStream());
        assertEquals("bad.ber", failed.getSourceFile());
        assertTrue(failed.getError().startsWith("candidate usage.fraud.candidates-"), failed.getError());
        assertTrue(failed.getError().contains("cannot be decoded"), failed.getError());

        // the next file is still screened
        FraudVerdictEvent v = got.get(goodId).get(0);
        assertTrue(v.getSuspicious());
        assertEquals(FmsFeedRecord.format(u), v.getFmsRecord());
        assertEquals(ScreeningStatus.SCREENED, files.get(goodId).getStatus());
        assertCommitted(UmsTopics.USAGE_FRAUD_CANDIDATES);
    }

    private static UsageRecord record(String file, long durationSec) {
        UsageRecord u = new UsageRecord();
        u.setSourceStream("MSC_SG");
        u.setSourceFile(file);
        u.setRecordType("VMO");
        u.setZone("INTL_ROW");
        u.setDurationSec(durationSec);
        u.setStartTime(new java.util.Date(0));
        return u;
    }

    private void publish(String screeningId, List<UsageRecord> records) {
        publish(screeningId, records, -1);
    }

    /** As UMS does it: one transaction per file, key stream/file, schema and screening id headers. */
    private void publish(String screeningId, List<UsageRecord> records, int undecodable) {
        producer.beginTransaction();
        for (int i = 0; i < records.size(); i++) {
            UsageRecord u = records.get(i);
            ProducerRecord<String, byte[]> r = new ProducerRecord<>(UmsTopics.USAGE_FRAUD_CANDIDATES,
                    UmsTopics.key(u.getSourceStream(), u.getSourceFile()),
                    i == undecodable ? new byte[] {1, 2, 3}
                            : UmsWireCodec.USAGE_FRAUD_CANDIDATES.encode(FraudCandidateMapper.toAvro(screeningId, i, records.size(), u)));
            r.headers().add(UmsTopics.HEADER_SCHEMA, UmsWireCodec.USAGE_FRAUD_CANDIDATES.schemaHeader().getBytes(StandardCharsets.US_ASCII));
            r.headers().add(UmsTopics.HEADER_SCREENING_ID, screeningId.getBytes(StandardCharsets.UTF_8));
            producer.send(r);
        }
        producer.commitTransaction();
    }

    /** usage.fraud.files events of the last receive, by screeningId */
    private final Map<String, FraudFileEvent> files = new HashMap<>();

    private Map<String, TreeMap<Integer, FraudVerdictEvent>> receive(int verdicts, int fileEvents) {
        Map<String, TreeMap<Integer, FraudVerdictEvent>> got = new HashMap<>();
        files.clear();
        int n = 0;
        long deadline = System.currentTimeMillis() + 60000;
        while ((n < verdicts || files.size() < fileEvents) && System.currentTimeMillis() < deadline) {
            for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
                Header h = r.headers().lastHeader(UmsTopics.HEADER_SCHEMA);
                assertNotNull(h, "schema header");
                assertEquals(SchemaVersions.header(r.topic()), new String(h.value(), StandardCharsets.US_ASCII));
                if (r.topic().equals(UmsTopics.USAGE_FRAUD_FILES)) {
                    FraudFileEvent e = UmsWireCodec.USAGE_FRAUD_FILES.decode(r.value());
                    assertEquals(UmsTopics.key(e.getSourceStream(), e.getSourceFile()), r.key(), "key");
                    assertNull(files.put(e.getScreeningId(), e), "duplicate file event " + e);
                    continue;
                }
                FraudVerdictEvent v = UmsWireCodec.USAGE_FRAUD.decode(r.value());
                assertEquals(UmsTopics.key(v.getSourceStream(), v.getSourceFile()), r.key(), "key");
                assertNull(got.computeIfAbsent(v.getScreeningId(), k -> new TreeMap<>()).put(v.getRecordIndex(), v),
                        "duplicate verdict " + v);
                n++;
            }
        }
        assertEquals(verdicts, n, "verdicts within 60s");
        assertEquals(fileEvents, files.size(), "usage.fraud.files events within 60s");
        for (int i = 0; i < 3; i++) {
            assertTrue(consumer.poll(Duration.ofMillis(100)).isEmpty(), "unexpected event after the last one");
        }
        return got;
    }

    /** The service's consumer offsets were committed with its verdicts (no candidate left to replay). */
    private void assertCommitted(String topic) throws Exception {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        try (AdminClient admin = AdminClient.create(p)) {
            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets("fraud-svc").partitionsToOffsetAndMetadata().get();
            List<TopicPartition> tps = new ArrayList<>();
            for (PartitionInfo pi : consumer.partitionsFor(topic)) {
                tps.add(new TopicPartition(topic, pi.partition()));
            }
            Map<TopicPartition, Long> end = consumer.endOffsets(tps);
            long ahead = 0;
            for (TopicPartition tp : tps) {
                OffsetAndMetadata o = committed.get(tp);
                // the end offset includes the commit markers of the test producer's transactions
                ahead += end.get(tp) - (o == null ? 0 : o.offset());
            }
            assertFalse(committed.isEmpty(), "fraud-svc committed no offsets");
            assertTrue(ahead <= tps.size(), topic + ": " + ahead + " candidate offsets not committed");
        }
    }

    /** The fraud-stage view of a DWH feed line (DwhFeedWriter columns). */
    static List<UsageRecord> candidatesFromDwh(File f) throws Exception {
        SimpleDateFormat utc = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        utc.setTimeZone(TimeZone.getTimeZone("UTC"));
        List<UsageRecord> l = new ArrayList<>();
        List<String> lines = Files.readAllLines(f.toPath(), StandardCharsets.ISO_8859_1);
        assertEquals("RECORD_TYPE,ACCOUNT_NO,MSISDN,OTHER_PARTY,START_UTC,DURATION,VOLUME_BYTES,ZONE,ROAMING,PARTNER,"
                + "BAND,RATE_PLAN,PAYMENT_TYPE,PARTIALS,SOURCE_STREAM,SOURCE_FILE,SOURCE_POS", lines.get(0), f + " header");
        for (String line : lines.subList(1, lines.size())) {
            if (line.isEmpty() || line.startsWith("#")) continue;
            String[] c = line.split(",", -1);
            UsageRecord u = new UsageRecord();
            u.setRecordType(c[0]);
            u.setAccountNo(blankToNull(c[1]));
            u.setServedMsisdn(c[2]);
            u.setOtherParty(blankToNull(c[3]));
            u.setStartTime(utc.parse(c[4]));
            u.setDurationSec(Long.parseLong(c[5]));
            u.setVolumeBytes(Long.parseLong(c[6]));
            u.setZone(blankToNull(c[7]));
            u.setRoaming("Y".equals(c[8]));
            u.setRoamingPartner(blankToNull(c[9]));
            u.setTariffBand(blankToNull(c[10]));
            u.setRatePlan(blankToNull(c[11]));
            u.setPaymentType(blankToNull(c[12]));
            u.setPartialCount(Integer.parseInt(c[13]));
            u.setSourceStream(c[14]);
            u.setSourceFile(c[15]);
            u.setSourcePosition(Integer.parseInt(c[16]));
            l.add(u);
        }
        return l;
    }

    private static String blankToNull(String s) {
        return s.isEmpty() ? null : s;
    }
}

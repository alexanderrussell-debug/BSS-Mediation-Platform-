package com.meridiantel.bss.ums.billingsvc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import com.meridiantel.bss.ums.TestDirs;
import com.meridiantel.bss.ums.avro.BillcoreFileEvent;
import com.meridiantel.bss.ums.avro.BillcoreStatus;
import com.meridiantel.bss.ums.avro.BillingFileEvent;
import com.meridiantel.bss.ums.avro.UsageBillingEvent;
import com.meridiantel.bss.ums.contract.BillingRecordMapper;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.output.BillingUdrWriter;
import com.meridiantel.bss.ums.output.FileSequence;

/**
 * Producer/consumer contract of {@code ums.billing.mode=kafka}. A stub {@code billcore-udr-adapter}
 * built only from {@code ums-contracts} and {@code ums-core} consumes {@code usage.billing} /
 * {@code usage.billing.files} and replies on {@code usage.billcore.files}; {@link KafkaBillingSink}
 * must publish every postpaid record in order with valid keys/headers and handle completion,
 * failure, timeout and abort cleanly.
 */
public class KafkaBillingSinkContractTest {

    static EmbeddedKafkaBroker broker;
    static File outDir;
    static File stateDir;
    static Thread stub;
    static final AtomicBoolean running = new AtomicBoolean(true);
    static volatile boolean stubPaused;
    static final AtomicInteger stubPublishedEvents = new AtomicInteger();

    @BeforeAll
    public static void start() throws Exception {
        broker = new EmbeddedKafkaKraftBroker(1, 3)
                .brokerProperties(Map.of("transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1", "offsets.topic.replication.factor", "1"));
        broker.afterPropertiesSet();
        try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", broker.getBrokersAsString()))) {
            admin.createTopics(List.of(
                    new NewTopic(UmsTopics.USAGE_BILLING, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_BILLING_FILES, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_BILLCORE_FILES, 3, (short) 1))).all().get();
        }
        outDir = Files.createTempDirectory("ums-billcore-out").toFile();
        stateDir = Files.createTempDirectory("ums-billcore-state").toFile();
        stub = new Thread(KafkaBillingSinkContractTest::stubBillcoreAdapter, "stub-billcore-adapter");
        stub.setDaemon(true);
        stub.start();
    }

    @AfterAll
    public static void stop() throws Exception {
        running.set(false);
        stub.join(5000);
        broker.destroy();
        TestDirs.delete(outDir);
        TestDirs.delete(stateDir);
    }

    @Test
    public void publishesPostpaidRecordsAndMatchesLocalBillingUdrWriter() throws Exception {
        StreamConfig cfg = new StreamConfig();
        cfg.setName("PGW_SG");
        cfg.setTimezone("Asia/Singapore");

        UsageRecord r0 = sampleRecord("PGW_SG", "PGW_SG01_202506141000_0001.csv", 1, "GPR", "SG10000001",
                "6591000001", "", 1749868200000L, 180, 52428800L, "DATA_HOME", false, "", "PEAK", "POST5G_M");
        UsageRecord r1 = sampleRecord("PGW_SG", "PGW_SG01_202506141000_0001.csv", 6, "GPR", "SG10000005",
                "6591000005", "", 1749868380000L, 540, 629145600L, "DATA_ROAM", true, "PARTNER-KR1", "PEAK", "POST5G_XL");

        KafkaBillingSinkFactory factory = new KafkaBillingSinkFactory(broker.getBrokersAsString(), Duration.ofSeconds(15));
        KafkaBillingSink sink = (KafkaBillingSink) factory.open(outDir.getAbsolutePath(), cfg,
                "PGW_SG01_202506141000_0001.csv", 1L, "20250615100000");
        sink.write(r0);
        sink.write(r1);
        sink.finish();
        sink.close();

        File[] written = outDir.listFiles((d, name) -> name.startsWith("UDR_PGW_SG_") && name.endsWith("_1.dat"));
        assertNotNull(written);
        assertEquals(1, written.length);

        File expectedDir = Files.createTempDirectory("expected-local").toFile();
        try {
            BillingUdrWriter local = new BillingUdrWriter(
                    expectedDir.getAbsolutePath(), "local.dat", 1L, "PGW_SG", "Asia/Singapore");
            local.write(r0);
            local.write(r1);
            local.close();

            List<String> expected = Files.readAllLines(new File(expectedDir, "local.dat").toPath(), StandardCharsets.ISO_8859_1);
            List<String> actual = Files.readAllLines(written[0].toPath(), StandardCharsets.ISO_8859_1);
            assertEquals(expected.size(), actual.size());
            assertEquals(maskHeaderTs(expected.get(0)), maskHeaderTs(actual.get(0)));
            for (int i = 1; i < expected.size(); i++) {
                assertEquals(expected.get(i), actual.get(i), "line " + i);
            }
        } finally {
            TestDirs.delete(expectedDir);
        }
    }

    @Test
    public void failedAdapterResponseThrowsIOException() {
        StreamConfig cfg = new StreamConfig();
        cfg.setName("MSC_SG");
        cfg.setTimezone("Asia/Singapore");

        KafkaBillingSink sink = new KafkaBillingSink(
                broker.getBrokersAsString(), Duration.ofSeconds(15), cfg, "CDR_FAIL.ber");
        IOException ex = assertThrows(IOException.class, sink::finish);
        assertTrue(ex.getMessage().contains("disk full"));
        sink.close();
    }

    @Test
    public void timeoutWhenAdapterDownThrowsIOException() {
        StreamConfig cfg = new StreamConfig();
        cfg.setName("MSC_ID");
        cfg.setTimezone("Asia/Jakarta");

        stubPaused = true;
        try {
            KafkaBillingSink sink = new KafkaBillingSink(
                    broker.getBrokersAsString(), Duration.ofMillis(600), cfg, "CDR_TIMEOUT.ber");
            assertThrows(IOException.class, sink::finish);
            sink.close();
        } finally {
            stubPaused = false;
        }
    }

    @Test
    public void abortedFileCloseWithoutFinishPublishesNothing() throws Exception {
        StreamConfig cfg = new StreamConfig();
        cfg.setName("SMSC_SG");
        cfg.setTimezone("Asia/Singapore");

        int before = stubPublishedEvents.get();
        KafkaBillingSink sink = new KafkaBillingSink(
                broker.getBrokersAsString(), Duration.ofSeconds(5), cfg, "SMSC_ABORT.txt");
        sink.write(sampleRecord("SMSC_SG", "SMSC_ABORT.txt", 1, "SMO", "SG10000001",
                "6591000001", "6591000002", 1749868800000L, 0, 0L, "SG_LOCAL", false, "", "PEAK", "POST5G_M"));
        sink.close();
        Thread.sleep(300);
        assertEquals(before, stubPublishedEvents.get());
    }

    private static void stubBillcoreAdapter() {
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "stub-billcore-adapter");
        cp.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        pp.put(ProducerConfig.ACKS_CONFIG, "all");
        pp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        Map<String, List<UsageBillingEvent>> recordsByHandoff = new HashMap<>();
        Map<String, BillingFileEvent> filesByHandoff = new HashMap<>();

        try (KafkaConsumer<String, byte[]> c = new KafkaConsumer<>(cp, new StringDeserializer(), new ByteArrayDeserializer());
             KafkaProducer<String, byte[]> p = new KafkaProducer<>(pp, new StringSerializer(), new ByteArraySerializer())) {
            c.subscribe(List.of(UmsTopics.USAGE_BILLING, UmsTopics.USAGE_BILLING_FILES));
            while (running.get()) {
                if (stubPaused) {
                    Thread.sleep(50);
                    continue;
                }
                for (ConsumerRecord<String, byte[]> r : c.poll(Duration.ofMillis(100))) {
                    Header h = r.headers().lastHeader(UmsTopics.HEADER_SCHEMA);
                    if (h == null) {
                        throw new AssertionError("missing ums-schema header on " + r.topic());
                    }
                    if (UmsTopics.USAGE_BILLING.equals(r.topic())) {
                        UsageBillingEvent ev = UmsWireCodec.USAGE_BILLING.decode(r.value());
                        recordsByHandoff.computeIfAbsent(ev.getHandoffId(), k -> new ArrayList<>()).add(ev);
                        maybeComplete(p, ev.getHandoffId(), recordsByHandoff, filesByHandoff);
                    } else if (UmsTopics.USAGE_BILLING_FILES.equals(r.topic())) {
                        BillingFileEvent ev = UmsWireCodec.USAGE_BILLING_FILES.decode(r.value());
                        filesByHandoff.put(ev.getHandoffId(), ev);
                        maybeComplete(p, ev.getHandoffId(), recordsByHandoff, filesByHandoff);
                    }
                }
            }
        } catch (Exception e) {
            if (running.get()) {
                throw new RuntimeException(e);
            }
        }
    }

    private static void maybeComplete(KafkaProducer<String, byte[]> producer, String handoffId,
            Map<String, List<UsageBillingEvent>> recordsByHandoff,
            Map<String, BillingFileEvent> filesByHandoff) throws Exception {
        BillingFileEvent file = filesByHandoff.get(handoffId);
        List<UsageBillingEvent> recs = recordsByHandoff.getOrDefault(handoffId, List.of());
        if (file == null || recs.size() != file.getRecordCount()) {
            return;
        }
        filesByHandoff.remove(handoffId);
        recordsByHandoff.remove(handoffId);
        stubPublishedEvents.incrementAndGet();

        String key = UmsTopics.key(file.getSourceStream(), file.getSourceFile());
        BillcoreFileEvent ack;
        if (file.getSourceFile().contains("FAIL")) {
            ack = BillcoreFileEvent.newBuilder()
                    .setHandoffId(handoffId).setSourceStream(file.getSourceStream())
                    .setSourceFile(file.getSourceFile()).setFileSeq(0L).setRecordCount(0)
                    .setStatus(BillcoreStatus.FAILED).setError("disk full").build();
        } else {
            long seq = FileSequence.nextSeq(stateDir.getAbsolutePath(), file.getSourceStream());
            String name = "UDR_" + file.getSourceStream() + "_20250615100000_" + seq + ".dat";
            UsageRecord[] ordered = new UsageRecord[recs.size()];
            for (UsageBillingEvent e : recs) {
                ordered[e.getRecordIndex()] = BillingRecordMapper.fromAvro(e.getRecord());
            }
            BillingUdrWriter w = new BillingUdrWriter(
                    outDir.getAbsolutePath(), name, seq, file.getSourceStream(), file.getTimezone());
            for (UsageRecord u : ordered) {
                w.write(u);
            }
            w.close();
            ack = BillcoreFileEvent.newBuilder()
                    .setHandoffId(handoffId).setSourceStream(file.getSourceStream())
                    .setSourceFile(file.getSourceFile()).setFileSeq(seq)
                    .setOutputFile(ordered.length == 0 ? null : name).setRecordCount(ordered.length)
                    .setStatus(ordered.length == 0 ? BillcoreStatus.EMPTY : BillcoreStatus.WRITTEN).build();
        }
        ProducerRecord<String, byte[]> rec = new ProducerRecord<>(
                UmsTopics.USAGE_BILLCORE_FILES, key, UmsWireCodec.USAGE_BILLCORE_FILES.encode(ack));
        rec.headers().add(UmsTopics.HEADER_SCHEMA,
                UmsWireCodec.USAGE_BILLCORE_FILES.schemaHeader().getBytes(StandardCharsets.US_ASCII));
        producer.send(rec).get();
    }

    private static String maskHeaderTs(String header) {
        return header.substring(0, 9) + "XXXXXXXXXXXXXX" + header.substring(23);
    }

    private static UsageRecord sampleRecord(String stream, String file, int pos, String type, String acct,
            String msisdn, String other, long startMs, long dur, long vol, String zone,
            boolean roaming, String partner, String band, String plan) {
        UsageRecord u = new UsageRecord();
        u.setSourceStream(stream);
        u.setSourceFile(file);
        u.setSourcePosition(pos);
        u.setRecordType(type);
        u.setAccountNo(acct);
        u.setServedMsisdn(msisdn);
        u.setOtherParty(other);
        u.setStartTime(new Date(startMs));
        u.setDurationSec(dur);
        u.setVolumeBytes(vol);
        u.setZone(zone);
        u.setRoaming(roaming);
        u.setRoamingPartner(partner);
        u.setTariffBand(band);
        u.setRatePlan(plan);
        u.setPaymentType("POSTPAID");
        return u;
    }
}

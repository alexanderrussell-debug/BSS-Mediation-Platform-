package com.meridiantel.bss.ums.svc.billcore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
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

import com.meridiantel.bss.ums.avro.BillcoreFileEvent;
import com.meridiantel.bss.ums.avro.BillcoreStatus;
import com.meridiantel.bss.ums.avro.BillingFileEvent;
import com.meridiantel.bss.ums.avro.UsageBillingEvent;
import com.meridiantel.bss.ums.contract.BillingRecordMapper;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.output.BillingUdrWriter;

/**
 * Contract test of billcore-udr-adapter against an embedded Kafka broker:
 * verifies consumption of usage.billing / usage.billing.files (read_committed), exact UDR v2 file
 * output matching BillingUdrWriter in ums-core, recordIndex ordering, per-stream file sequence
 * incrementing, empty file handling, and transactional publication of usage.billcore.files.
 */
@SpringBootTest(properties = "billcore.poll-timeout-ms=50")
@EmbeddedKafka(partitions = 3, brokerProperties = {
        "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1",
        "offsets.topic.replication.factor=1" })
public class BillcoreAdapterContractTest {

    static final Path OUTPUT_DIR;
    static final Path STATE_DIR;

    static {
        try {
            OUTPUT_DIR = Files.createTempDirectory("billcore-output");
            STATE_DIR = Files.createTempDirectory("billcore-state");
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("billcore.output-dir", OUTPUT_DIR::toString);
        r.add("billcore.state-dir", STATE_DIR::toString);
        r.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers"));
    }

    @Autowired
    EmbeddedKafkaBroker broker;

    private KafkaConsumer<String, byte[]> consumer;

    @BeforeEach
    public void openConsumer() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumer = new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer());
        List<TopicPartition> tps = new ArrayList<>();
        for (PartitionInfo pi : consumer.partitionsFor(UmsTopics.USAGE_BILLCORE_FILES)) {
            tps.add(new TopicPartition(UmsTopics.USAGE_BILLCORE_FILES, pi.partition()));
        }
        consumer.assign(tps);
        consumer.seekToEnd(tps);
        tps.forEach(consumer::position);
    }

    @AfterEach
    public void closeConsumer() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    public void writesUdrV2MatchingInProcessWriterAndPreservesOrderAndSequences() throws Exception {
        UsageRecord r0 = sampleRecord("PGW_SG", "PGW_SG01_202506141000_0001.csv", 1, "GPR", "SG10000001",
                "6591000001", "", 1749868200000L, 180, 52428800L, "DATA_HOME", false, "", "PEAK", "POST5G_M");
        UsageRecord r1 = sampleRecord("PGW_SG", "PGW_SG01_202506141000_0001.csv", 6, "GPR", "SG10000005",
                "6591000005", "", 1749868380000L, 540, 629145600L, "DATA_ROAM", true, "PARTNER-KR1", "PEAK", "POST5G_XL");

        // Publish out of order (recordIndex 1 before 0) to prove recordIndex reassembly
        String handoff1 = "h-" + UUID.randomUUID();
        publishBatch(handoff1, "PGW_SG", "PGW_SG01_202506141000_0001.csv", "Asia/Singapore",
                List.of(r0, r1), true);

        ConsumerRecord<String, byte[]> ack1 = awaitBillcoreEvent(handoff1);
        assertEquals(UmsTopics.key("PGW_SG", "PGW_SG01_202506141000_0001.csv"), ack1.key());
        Header h = ack1.headers().lastHeader(UmsTopics.HEADER_SCHEMA);
        assertNotNull(h);
        assertEquals(UmsWireCodec.USAGE_BILLCORE_FILES.schemaHeader(),
                new String(h.value(), StandardCharsets.US_ASCII));

        BillcoreFileEvent ev1 = UmsWireCodec.USAGE_BILLCORE_FILES.decode(ack1.value());
        assertEquals(BillcoreStatus.WRITTEN, ev1.getStatus());
        assertEquals(1L, ev1.getFileSeq());
        assertEquals(2, ev1.getRecordCount());
        assertNotNull(ev1.getOutputFile());
        assertNull(ev1.getError());

        // Compare written UDR file line-by-line against direct BillingUdrWriter output
        Path expectedDir = Files.createTempDirectory("expected-udr");
        BillingUdrWriter ref = new BillingUdrWriter(
                expectedDir.toString(), "expected.dat", 1L, "PGW_SG", "Asia/Singapore");
        ref.write(r0);
        ref.write(r1);
        ref.close();

        List<String> expectedLines = Files.readAllLines(expectedDir.resolve("expected.dat"), StandardCharsets.ISO_8859_1);
        List<String> actualLines = Files.readAllLines(OUTPUT_DIR.resolve(ev1.getOutputFile()), StandardCharsets.ISO_8859_1);
        assertEquals(expectedLines.size(), actualLines.size());
        // Header: ignore the 14-char CREATED timestamp (positions 9..23)
        assertEquals(maskHeaderTs(expectedLines.get(0)), maskHeaderTs(actualLines.get(0)));
        // Every detail line and the trailer (including checksum) must be byte-for-byte identical
        for (int i = 1; i < expectedLines.size(); i++) {
            assertEquals(expectedLines.get(i), actualLines.get(i), "line " + i);
        }

        // Second file for the same stream must advance sequence to 2
        UsageRecord r2 = sampleRecord("PGW_SG", "PGW_SG01_202506141000_0002.csv", 1, "GPR", "SG10000008",
                "6591000008", "", 1749868320000L, 510, 314572800L, "DATA_HOME", false, "", "PEAK", "POST4G_S");
        String handoff2 = "h-" + UUID.randomUUID();
        publishBatch(handoff2, "PGW_SG", "PGW_SG01_202506141000_0002.csv", "Asia/Singapore",
                List.of(r2), false);

        BillcoreFileEvent ev2 = UmsWireCodec.USAGE_BILLCORE_FILES.decode(awaitBillcoreEvent(handoff2).value());
        assertEquals(BillcoreStatus.WRITTEN, ev2.getStatus());
        assertEquals(2L, ev2.getFileSeq());
        assertEquals(1, ev2.getRecordCount());
        assertTrue(new File(OUTPUT_DIR.toFile(), ev2.getOutputFile()).isFile());
    }

    @Test
    public void emptyFileAllocatesSeqAndDeletesTmpWithoutCreatingDatFile() throws Exception {
        String handoff = "h-" + UUID.randomUUID();
        publishBatch(handoff, "SMSC_SG", "SMSC_EMPTY_0001.txt", "Asia/Singapore", List.of(), false);

        BillcoreFileEvent ev = UmsWireCodec.USAGE_BILLCORE_FILES.decode(awaitBillcoreEvent(handoff).value());
        assertEquals(BillcoreStatus.EMPTY, ev.getStatus());
        assertEquals(1L, ev.getFileSeq());
        assertEquals(0, ev.getRecordCount());
        assertNull(ev.getOutputFile());
        assertNull(ev.getError());

        File[] files = OUTPUT_DIR.toFile().listFiles((d, name) -> name.contains("SMSC_SG"));
        assertTrue(files == null || files.length == 0, "no UDR or .tmp file should remain for empty batch");
        assertFalse(Files.exists(OUTPUT_DIR.resolve("UDR_SMSC_SG_1.dat.tmp")));
    }

    private void publishBatch(String handoffId, String stream, String file, String tz,
            List<UsageRecord> records, boolean reverseOrder) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "test-pub-" + handoffId);
        String key = UmsTopics.key(stream, file);
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(p, new StringSerializer(), new ByteArraySerializer())) {
            producer.initTransactions();
            producer.beginTransaction();
            int n = records.size();
            for (int step = 0; step < n; step++) {
                int idx = reverseOrder ? (n - 1 - step) : step;
                UsageBillingEvent ev = UsageBillingEvent.newBuilder()
                        .setHandoffId(handoffId).setRecordIndex(idx).setFileRecordCount(n)
                        .setRecord(BillingRecordMapper.toAvro(records.get(idx))).build();
                ProducerRecord<String, byte[]> rec = new ProducerRecord<>(
                        UmsTopics.USAGE_BILLING, key, UmsWireCodec.USAGE_BILLING.encode(ev));
                rec.headers().add(UmsTopics.HEADER_SCHEMA,
                        UmsWireCodec.USAGE_BILLING.schemaHeader().getBytes(StandardCharsets.US_ASCII));
                producer.send(rec);
            }
            BillingFileEvent done = BillingFileEvent.newBuilder()
                    .setHandoffId(handoffId).setSourceStream(stream).setSourceFile(file)
                    .setTimezone(tz).setRecordCount(n).build();
            ProducerRecord<String, byte[]> doneRec = new ProducerRecord<>(
                    UmsTopics.USAGE_BILLING_FILES, key, UmsWireCodec.USAGE_BILLING_FILES.encode(done));
            doneRec.headers().add(UmsTopics.HEADER_SCHEMA,
                    UmsWireCodec.USAGE_BILLING_FILES.schemaHeader().getBytes(StandardCharsets.US_ASCII));
            producer.send(doneRec);
            producer.commitTransaction();
        }
    }

    private ConsumerRecord<String, byte[]> awaitBillcoreEvent(String handoffId) {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
                BillcoreFileEvent e = UmsWireCodec.USAGE_BILLCORE_FILES.decode(r.value());
                if (handoffId.equals(e.getHandoffId())) {
                    return r;
                }
            }
        }
        throw new AssertionError("timed out waiting for BillcoreFileEvent for " + handoffId);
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

package com.meridiantel.bss.ums.svc.decoder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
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
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.meridiantel.bss.ums.avro.DecodeStatus;
import com.meridiantel.bss.ums.avro.DecodedFileEvent;
import com.meridiantel.bss.ums.avro.UsageRawEvent;
import com.meridiantel.bss.ums.avro.UsageRecordData;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;
import com.meridiantel.bss.ums.contract.DecoderHandoff;
import com.meridiantel.bss.ums.contract.SchemaVersions;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.decode.DecoderFactory;

/**
 * Producer-side contract of decoder-svc, against an embedded broker: every golden-master input
 * file handed off to the running service comes out on usage.raw / usage.rejected / usage.files
 * exactly as the in-process decoder (what ums-mediation does with ums.decode.mode=local) decodes it.
 */
@SpringBootTest(properties = "decoder.poll-interval-ms=50")
@EmbeddedKafka(partitions = 3, brokerProperties = {
        "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1",
        "offsets.topic.replication.factor=1" })
public class DecoderServiceContractTest {

    static final File GOLDEN_INPUT = new File("../ums-mediation/golden-master/golden/input");
    static final File UMS_PROPERTIES = new File("../ums-mediation/src/main/resources/ums.properties");
    static final Path INBOX;

    static {
        try {
            INBOX = Files.createTempDirectory("decoder-inbox");
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("decoder.inbox", INBOX::toString);
        r.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers"));
    }

    @Autowired
    EmbeddedKafkaBroker broker;

    private KafkaConsumer<String, byte[]> consumer;

    @BeforeEach
    public void subscribeAtEnd() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumer = new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer());
        List<TopicPartition> tps = new ArrayList<>();
        for (String t : List.of(UmsTopics.USAGE_RAW, UmsTopics.USAGE_REJECTED, UmsTopics.USAGE_FILES)) {
            List<PartitionInfo> parts = null;
            long deadline = System.currentTimeMillis() + 30000;
            while ((parts == null || parts.isEmpty()) && System.currentTimeMillis() < deadline) {
                parts = consumer.partitionsFor(t, Duration.ofSeconds(5));
            }
            assertNotNull(parts, t + " not created by decoder-svc");
            assertEquals(3, parts.size(), t + " partitions");
            for (PartitionInfo pi : parts) {
                tps.add(new TopicPartition(t, pi.partition()));
            }
        }
        consumer.assign(tps);
        consumer.seekToEnd(tps);
        tps.forEach(consumer::position);
    }

    @AfterEach
    public void close() {
        consumer.close();
    }

    @Test
    public void goldenInputDecodesExactlyLikeTheInProcessDecoder() throws Exception {
        Properties ums = new Properties();
        try (InputStream in = new FileInputStream(UMS_PROPERTIES)) {
            ums.load(in);
        }
        Map<String, StreamConfig> handoffs = new HashMap<>();
        Map<String, File> files = new HashMap<>();
        File[] streams = GOLDEN_INPUT.listFiles(File::isDirectory);
        assertNotNull(streams, "golden input missing: " + GOLDEN_INPUT.getAbsolutePath());
        for (File streamDir : streams) {
            StreamConfig cfg = new StreamConfig();
            cfg.setName(streamDir.getName());
            cfg.setType(ums.getProperty("stream." + cfg.getName() + ".type"));
            cfg.setTimezone(ums.getProperty("stream." + cfg.getName() + ".timezone"));
            cfg.setCountry(ums.getProperty("stream." + cfg.getName() + ".country"));
            for (File f : streamDir.listFiles()) {
                String id = UUID.randomUUID().toString();
                DecoderHandoff.write(INBOX.toFile(), id, cfg, f);
                handoffs.put(id, cfg);
                files.put(id, f);
            }
        }
        assertEquals(5, handoffs.size(), "golden input files");

        Received got = receive(handoffs.size());
        int rejectedTotal = 0;
        for (Map.Entry<String, StreamConfig> e : handoffs.entrySet()) {
            String id = e.getKey();
            StreamConfig cfg = e.getValue();
            File f = files.get(id);
            DecodedFileEvent done = got.files.get(id);
            assertNotNull(done, "no usage.files event for " + f);
            assertEquals(DecodeStatus.DECODED, done.getStatus(), f + ": " + done.getError());
            assertEquals(cfg.getName(), done.getSourceStream());
            assertEquals(f.getName(), done.getSourceFile());

            @SuppressWarnings("unchecked")
            List<UsageRecord> expected = new DecoderFactory().getDecoder(cfg.getType()).decode(f, cfg);
            TreeMap<Integer, UsageRecordData> actual = new TreeMap<>();
            int raw = 0;
            int rejected = 0;
            for (UsageRawEvent r : got.raw.getOrDefault(id, List.of())) {
                assertEquals(expected.size(), r.getFileRecordCount());
                assertNull(actual.put(r.getRecordIndex(), r.getRecord()), "duplicate index " + r.getRecordIndex());
                assertNull(r.getRecord().getExtra().get("DECODE_ERROR"), "decode error on usage.raw");
                raw++;
            }
            for (UsageRejectedEvent r : got.rejected.getOrDefault(id, List.of())) {
                assertEquals(expected.size(), r.getFileRecordCount());
                assertNull(actual.put(r.getRecordIndex(), r.getRecord()), "duplicate index " + r.getRecordIndex());
                assertEquals("R00", r.getReasonCode());
                assertEquals("Decode error: " + r.getRecord().getExtra().get("DECODE_ERROR"), r.getReason());
                rejected++;
            }
            assertEquals(raw, done.getRecordCount(), f + " recordCount");
            assertEquals(rejected, done.getRejectedCount(), f + " rejectedCount");
            assertEquals(expected.size(), actual.size(), f + " records");
            for (int i = 0; i < expected.size(); i++) {
                assertEquals(UsageRecordMapper.toAvro(expected.get(i)), actual.get(i), f + " record " + i);
            }
            rejectedTotal += rejected;
        }
        // the two R00 lines of the golden reject files: PGW_SG01_..._0001.csv #8, SMSC_SG01_..._0001.txt #6
        assertEquals(2, rejectedTotal, "R00 rejects in the golden input");
        for (ConsumerRecord<String, byte[]> r : got.all) {
            String id = handoffOf(r);
            assertEquals(UmsTopics.key(handoffs.get(id).getName(), files.get(id).getName()), r.key(), "key");
            Header h = r.headers().lastHeader(UmsTopics.HEADER_SCHEMA);
            assertNotNull(h, "schema header");
            assertEquals(SchemaVersions.header(r.topic()), new String(h.value(), StandardCharsets.US_ASCII));
        }
        assertEquals(0, DecoderHandoff.pending(INBOX.toFile()).length, "hand-offs left in inbox");
    }

    @Test
    public void unknownStreamTypeIsAFailedFileWithNoRecords() throws Exception {
        File f = INBOX.getParent().resolve("X_" + UUID.randomUUID() + ".dat").toFile();
        Files.writeString(f.toPath(), "whatever\n");
        StreamConfig cfg = new StreamConfig();
        cfg.setName("BOGUS_SG");
        cfg.setType("BOGUS");
        String id = UUID.randomUUID().toString();
        DecoderHandoff.write(INBOX.toFile(), id, cfg, f);

        Received got = receive(1);
        DecodedFileEvent done = got.files.get(id);
        assertEquals(DecodeStatus.FAILED, done.getStatus());
        assertEquals("No decoder for stream type BOGUS", done.getError());
        assertEquals(0, done.getRecordCount() + done.getRejectedCount());
        assertTrue(got.raw.isEmpty() && got.rejected.isEmpty());
        f.delete();
    }

    private static String handoffOf(ConsumerRecord<String, byte[]> r) {
        return switch (r.topic()) {
            case UmsTopics.USAGE_RAW -> UmsWireCodec.USAGE_RAW.decode(r.value()).getHandoffId();
            case UmsTopics.USAGE_REJECTED -> UmsWireCodec.USAGE_REJECTED.decode(r.value()).getHandoffId();
            default -> UmsWireCodec.USAGE_FILES.decode(r.value()).getHandoffId();
        };
    }

    static final class Received {
        final Map<String, List<UsageRawEvent>> raw = new HashMap<>();
        final Map<String, List<UsageRejectedEvent>> rejected = new HashMap<>();
        final Map<String, DecodedFileEvent> files = new HashMap<>();
        final List<ConsumerRecord<String, byte[]>> all = new ArrayList<>();

        /** every file event seen, and all records of each file (the topics are consumed independently) */
        boolean complete(int fileEvents) {
            if (files.size() < fileEvents) return false;
            for (DecodedFileEvent f : files.values()) {
                int n = raw.getOrDefault(f.getHandoffId(), List.of()).size()
                        + rejected.getOrDefault(f.getHandoffId(), List.of()).size();
                if (n < f.getRecordCount() + f.getRejectedCount()) return false;
            }
            return true;
        }
    }

    private Received receive(int fileEvents) {
        Received got = new Received();
        long deadline = System.currentTimeMillis() + 60000;
        while (!got.complete(fileEvents) && System.currentTimeMillis() < deadline) {
            for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
                got.all.add(r);
                switch (r.topic()) {
                    case UmsTopics.USAGE_RAW -> {
                        UsageRawEvent e = UmsWireCodec.USAGE_RAW.decode(r.value());
                        got.raw.computeIfAbsent(e.getHandoffId(), k -> new ArrayList<>()).add(e);
                    }
                    case UmsTopics.USAGE_REJECTED -> {
                        UsageRejectedEvent e = UmsWireCodec.USAGE_REJECTED.decode(r.value());
                        got.rejected.computeIfAbsent(e.getHandoffId(), k -> new ArrayList<>()).add(e);
                    }
                    default -> {
                        DecodedFileEvent e = UmsWireCodec.USAGE_FILES.decode(r.value());
                        got.files.put(e.getHandoffId(), e);
                    }
                }
            }
        }
        assertEquals(fileEvents, got.files.size(), "usage.files events within 60s");
        assertTrue(got.complete(fileEvents), "records of every file within 60s");
        for (int i = 0; i < 3; i++) {
            for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(100))) {
                throw new AssertionError("unexpected message after the last file: " + r);
            }
        }
        return got;
    }
}

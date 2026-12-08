package com.meridiantel.bss.ums.decodesvc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import com.meridiantel.bss.ums.TestDirs;
import com.meridiantel.bss.ums.avro.DecodeStatus;
import com.meridiantel.bss.ums.avro.DecodedFileEvent;
import com.meridiantel.bss.ums.avro.UsageRawEvent;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;
import com.meridiantel.bss.ums.contract.DecoderHandoff;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.decode.DecoderFactory;

/**
 * Consumer-side contract of ums.decode.mode=kafka. A stub decoder-svc built only from the
 * ums-contracts API (hand-off layout, Avro events, one transaction per file) answers hand-offs;
 * KafkaDecoder must return exactly what the in-process decoder returns for every golden-master
 * input file - same records, same order, R00 rejects still carrying DECODE_ERROR. decoder-svc's
 * DecoderServiceContractTest checks the producer side against the same contract.
 */
public class KafkaDecoderContractTest {

    static final File GOLDEN_INPUT = new File("golden-master/golden/input");
    static final String[][] STREAMS = {
        {"MSC_SG", "MSC_BER", "Asia/Singapore", "SG"},
        {"MSC_ID", "MSC_BER", "Asia/Jakarta", "ID"},
        {"PGW_SG", "PGW_CSV", "Asia/Singapore", "SG"},
        {"SMSC_SG", "SMSC_PIPE", "Asia/Singapore", "SG"},
    };

    static EmbeddedKafkaBroker broker;
    static File inbox;
    static Thread stub;
    static final AtomicBoolean running = new AtomicBoolean(true);
    /** when set, the stub ignores hand-offs (decoder-svc down) */
    static volatile boolean stubPaused;

    @BeforeAll
    public static void start() throws Exception {
        broker = new EmbeddedKafkaKraftBroker(1, 3)
                .brokerProperties(java.util.Map.of("transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1", "offsets.topic.replication.factor", "1"));
        broker.afterPropertiesSet();
        try (AdminClient admin = AdminClient.create(java.util.Map.of("bootstrap.servers", broker.getBrokersAsString()))) {
            admin.createTopics(List.of(new NewTopic(UmsTopics.USAGE_RAW, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_REJECTED, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_FILES, 3, (short) 1))).all().get();
        }
        inbox = Files.createTempDirectory("ums-decoder-inbox").toFile();
        stub = new Thread(KafkaDecoderContractTest::stubDecoderSvc, "stub-decoder-svc");
        stub.setDaemon(true);
        stub.start();
    }

    @AfterAll
    public static void stop() throws Exception {
        running.set(false);
        stub.join(5000);
        broker.destroy();
        TestDirs.delete(inbox);
    }

    private KafkaDecoder decoder(Duration timeout) {
        return new KafkaDecoder(broker.getBrokersAsString(), inbox, timeout);
    }

    static StreamConfig cfg(String[] s) {
        StreamConfig c = new StreamConfig();
        c.setName(s[0]);
        c.setType(s[1]);
        c.setTimezone(s[2]);
        c.setCountry(s[3]);
        return c;
    }

    @Test
    public void goldenInputDecodesLikeTheInProcessDecoder() throws Exception {
        int files = 0;
        int rejects = 0;
        for (String[] s : STREAMS) {
            StreamConfig cfg = cfg(s);
            for (File f : new File(GOLDEN_INPUT, s[0]).listFiles()) {
                List expected = new DecoderFactory().getDecoder(cfg.getType()).decode(f, cfg);
                List actual = decoder(Duration.ofSeconds(60)).decode(f, cfg);
                assertEquals(expected.size(), actual.size(), f.getName());
                for (int i = 0; i < expected.size(); i++) {
                    UsageRecord e = (UsageRecord) expected.get(i);
                    UsageRecord a = (UsageRecord) actual.get(i);
                    assertEquals(UsageRecordMapper.toAvro(e), UsageRecordMapper.toAvro(a), f.getName() + " #" + i);
                    assertEquals(e.getExtra(), a.getExtra());
                    if (e.getExtra().get("DECODE_ERROR") != null) rejects++;
                }
                files++;
            }
        }
        assertEquals(5, files);
        assertEquals(2, rejects, "R00 records in the golden input");
        assertEquals(0, DecoderHandoff.pending(inbox).length);
    }

    @Test
    public void failedFileIsAnIOExceptionWithTheDecoderMessage() throws Exception {
        File f = Files.createTempFile("SMSC_", ".txt").toFile();
        StreamConfig cfg = cfg(STREAMS[3]);
        cfg.setName("FAIL_ME");
        IOException e = assertThrows(IOException.class, () -> decoder(Duration.ofSeconds(60)).decode(f, cfg));
        assertEquals("stub: cannot read " + f.getName(), e.getMessage());
        f.delete();
    }

    @Test
    public void timeoutWithdrawsTheHandoff() throws Exception {
        stubPaused = true;
        try {
            File f = new File(GOLDEN_INPUT, "SMSC_SG").listFiles()[0];
            IOException e = assertThrows(IOException.class, () -> decoder(Duration.ofSeconds(3)).decode(f, cfg(STREAMS[3])));
            assertTrue(e.getMessage().startsWith("decoder-svc did not decode " + f.getName()), e.getMessage());
            assertEquals(0, DecoderHandoff.pending(inbox).length, "hand-off left behind");
        } finally {
            stubPaused = false;
        }
    }

    @Test
    public void unknownStreamTypeFailsBeforeHandoff() {
        KafkaDecoderFactory f = new KafkaDecoderFactory(broker.getBrokersAsString(), inbox, Duration.ofSeconds(1));
        assertThrows(IllegalArgumentException.class, () -> f.getDecoder("BOGUS"));
        assertFalse(inbox.list().length > 0);
    }

    /** Minimal decoder-svc: contract API only (see decoder-svc KafkaDecodedFilePublisher). */
    private static void stubDecoderSvc() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "stub-decoder-" + UUID.randomUUID());
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(p, new StringSerializer(), new ByteArraySerializer())) {
            producer.initTransactions();
            while (running.get()) {
                if (!stubPaused) {
                    for (File dir : DecoderHandoff.pending(inbox)) {
                        publish(producer, DecoderHandoff.read(dir));
                        DecoderHandoff.delete(dir);
                    }
                }
                Thread.sleep(50);
            }
        } catch (Exception e) {
            if (running.get()) throw new IllegalStateException(e);
        }
    }

    private static void publish(KafkaProducer<String, byte[]> producer, DecoderHandoff h) throws IOException {
        String key = UmsTopics.key(h.stream().getName(), h.file().getName());
        List records = List.of();
        String error = null;
        if ("FAIL_ME".equals(h.stream().getName())) {
            error = "stub: cannot read " + h.file().getName();
        } else {
            records = new DecoderFactory().getDecoder(h.stream().getType()).decode(h.file(), h.stream());
        }
        producer.beginTransaction();
        int raw = 0, rej = 0, n = records.size();
        // reverse order on purpose: the consumer must restore decoder order from recordIndex
        for (int i = n - 1; i >= 0; i--) {
            UsageRecord u = (UsageRecord) records.get(i);
            if (u.getExtra().get("DECODE_ERROR") != null) {
                send(producer, UmsWireCodec.USAGE_REJECTED, key, UmsWireCodec.USAGE_REJECTED.encode(
                        UsageRejectedEvent.newBuilder().setHandoffId(h.handoffId()).setRecordIndex(i).setFileRecordCount(n)
                                .setReason("Decode error: " + u.getExtra().get("DECODE_ERROR"))
                                .setRecord(UsageRecordMapper.toAvro(u)).build()));
                rej++;
            } else {
                send(producer, UmsWireCodec.USAGE_RAW, key, UmsWireCodec.USAGE_RAW.encode(
                        UsageRawEvent.newBuilder().setHandoffId(h.handoffId()).setRecordIndex(i).setFileRecordCount(n)
                                .setRecord(UsageRecordMapper.toAvro(u)).build()));
                raw++;
            }
        }
        send(producer, UmsWireCodec.USAGE_FILES, key, UmsWireCodec.USAGE_FILES.encode(DecodedFileEvent.newBuilder()
                .setHandoffId(h.handoffId()).setSourceStream(h.stream().getName()).setSourceFile(h.file().getName())
                .setStatus(error == null ? DecodeStatus.DECODED : DecodeStatus.FAILED).setError(error)
                .setRecordCount(raw).setRejectedCount(rej).build()));
        producer.commitTransaction();
    }

    private static void send(KafkaProducer<String, byte[]> producer, UmsWireCodec<?> codec, String key, byte[] value) {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(codec.topic(), key, value);
        r.headers().add(UmsTopics.HEADER_SCHEMA, codec.schemaHeader().getBytes(StandardCharsets.US_ASCII));
        producer.send(r);
    }
}

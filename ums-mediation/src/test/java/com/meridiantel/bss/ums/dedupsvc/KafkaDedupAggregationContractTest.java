package com.meridiantel.bss.ums.dedupsvc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Date;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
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
import com.meridiantel.bss.ums.audit.AuditLogger;
import com.meridiantel.bss.ums.avro.DedupFileEvent;
import com.meridiantel.bss.ums.avro.DedupMarkEvent;
import com.meridiantel.bss.ums.avro.DedupOutcome;
import com.meridiantel.bss.ums.avro.DedupResultEvent;
import com.meridiantel.bss.ums.avro.DedupStatus;
import com.meridiantel.bss.ums.avro.NormalizedRecordEvent;
import com.meridiantel.bss.ums.collect.CollectorFactory;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.ControlTotals;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.StreamConfigLoader;
import com.meridiantel.bss.ums.core.UmsConstants;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.decode.DecoderFactory;
import com.meridiantel.bss.ums.engine.StreamProcessor;
import com.meridiantel.bss.ums.process.DedupAggregationStage;
import com.meridiantel.bss.ums.process.DuplicateChecker;
import com.meridiantel.bss.ums.process.FraudRule;
import com.meridiantel.bss.ums.process.PartialCdrAggregator;
import com.meridiantel.bss.ums.process.RecordEnricher;
import com.meridiantel.bss.ums.process.RecordFilter;
import com.meridiantel.bss.ums.process.RecordNormalizer;
import com.meridiantel.bss.ums.process.RecordValidator;
import com.meridiantel.bss.ums.reference.RatingZoneTable;
import com.meridiantel.bss.ums.reference.RoamingPartnerTable;
import com.meridiantel.bss.ums.reference.SubscriberCache;
import com.meridiantel.bss.ums.tools.SampleCdrGenerator;

/**
 * Consumer-side contract of ums.dedup.mode=kafka. A stub dedup-aggregation-svc built only from the
 * ums-contracts API and the ums-core stage (one transaction per answer, results out of order)
 * answers; StreamProcessor with KafkaDedupAggregation must write exactly the outputs and control
 * totals of the in-process chain - duplicates (incl. within a file), held partials, RA-2024-031
 * sessions, UMS-301 recyclable rejects. dedup-aggregation-svc's DedupAggregationServiceContractTest
 * checks the producer side against the same contract.
 */
public class KafkaDedupAggregationContractTest {

    static EmbeddedKafkaBroker broker;
    static Thread stub;
    static final AtomicBoolean running = new AtomicBoolean(true);
    /** when set, the stub drops everything it reads (dedup-aggregation-svc down) */
    static volatile boolean stubPaused;
    static final List<File> dirs = new ArrayList<>();

    @BeforeAll
    public static void start() throws Exception {
        broker = new EmbeddedKafkaKraftBroker(1, 3)
                .brokerProperties(Map.of("transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1", "offsets.topic.replication.factor", "1"));
        broker.afterPropertiesSet();
        try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", broker.getBrokersAsString()))) {
            admin.createTopics(List.of(new NewTopic(UmsTopics.USAGE_NORMALIZED, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_DEDUPED, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_DEDUP_MARKS, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_DEDUP_FILES, 3, (short) 1))).all().get();
        }
        stub = new Thread(KafkaDedupAggregationContractTest::stubDedupSvc, "stub-dedup-aggregation-svc");
        stub.setDaemon(true);
        stub.start();
    }

    @AfterAll
    public static void stop() throws Exception {
        running.set(false);
        stub.join(5000);
        broker.destroy();
        dirs.forEach(TestDirs::delete);
    }

    static File tempDir(String name) throws IOException {
        File d = Files.createTempDirectory(name).toFile();
        dirs.add(d);
        return d;
    }

    @Test
    public void sampleRunsWriteWhatTheInProcessChainWrites() throws Exception {
        File local = tempDir("ums-dedup-local");
        File kafka = tempDir("ums-dedup-kafka");
        File input = tempDir("ums-dedup-input");
        new SampleCdrGenerator(input.getPath()).generateAll();
        try (KafkaDedupAggregation service = new KafkaDedupAggregation(broker.getBrokersAsString(), Duration.ofSeconds(60))) {
            StreamProcessor inProcess = processor(local, null);
            StreamProcessor viaService = processor(kafka, service);
            int files = 0;
            // day 1, then ops recycles the whole input (all duplicates, R10/R20 rejects recyclable)
            for (int day = 1; day <= 2; day++) {
                copyInput(input, local);
                copyInput(input, kafka);
                for (StreamConfig cfg : streams(local)) {
                    List expected = inProcess.processStream(cfg);
                    List actual = viaService.processStream(streams(kafka).stream()
                            .filter(c -> c.getName().equals(cfg.getName())).findFirst().get());
                    assertEquals(expected.size(), actual.size(), cfg.getName());
                    for (int i = 0; i < expected.size(); i++) {
                        assertEquals(totals((ControlTotals) expected.get(i)), totals((ControlTotals) actual.get(i)));
                        files++;
                    }
                }
            }
            assertEquals(10, files);
        }
        assertEquals(outputs(local), outputs(kafka));
        String billing = String.join("\n", outputs(kafka).values());
        assertTrue(billing.contains("2516582400"), "RA-2024-031: charging id 10002 billed with its long volume");
        assertTrue(!new File(kafka, "state/dedup.ser").exists(), "kafka mode keeps no local dedup state");
    }

    @Test
    public void failedFileIsAnErrorWithTheServiceMessage() throws Exception {
        File d = tempDir("ums-dedup-fail");
        try (KafkaDedupAggregation service = new KafkaDedupAggregation(broker.getBrokersAsString(), Duration.ofSeconds(60))) {
            StreamConfig cfg = cfg("FAIL_ME");
            IOException e = assertThrows(IOException.class,
                    () -> service.open(cfg, "F1", new int[] {0}, List.of(voice("FAIL_ME"))).next());
            assertEquals("stub: cannot process F1", e.getMessage());

            File in = new File(d, "input/FAIL_ME");
            in.mkdirs();
            File f = new File(in, "SMSC_FAIL_0001.txt");
            Files.writeString(f.toPath(), "M0001|6591000001|6591000002|" + DateFmt.now() + "|DELIVERED|SMSC01|1\n",
                    StandardCharsets.ISO_8859_1);
            cfg.setType("SMSC_PIPE");
            ControlTotals ct = processor(d, service).processFile(cfg, f);
            assertTrue(ct.status.startsWith("ERROR: stub: cannot process"), ct.status);
            assertEquals(0, ct.written);
            assertTrue(new File(d, "error/FAIL_ME/" + f.getName()).exists());
        }
    }

    @Test
    public void timeoutIsAnIOException() throws Exception {
        stubPaused = true;
        try (KafkaDedupAggregation service = new KafkaDedupAggregation(broker.getBrokersAsString(), Duration.ofSeconds(3))) {
            IOException e = assertThrows(IOException.class,
                    () -> service.open(cfg("SMSC_SG"), "F1", new int[] {0}, List.of(voice("SMSC_SG"))).next());
            assertTrue(e.getMessage().startsWith("dedup-aggregation-svc did not answer segment 0 of SMSC_SG/F1"), e.getMessage());
        } finally {
            stubPaused = false;
        }
    }

    // ------------------------------------------------------------------ wiring

    static final class DateFmt {
        static String now() {
            java.text.SimpleDateFormat f = new java.text.SimpleDateFormat("yyyyMMddHHmmss");
            f.setTimeZone(java.util.TimeZone.getTimeZone("Asia/Singapore"));
            return f.format(new Date(System.currentTimeMillis() - 3600_000L));
        }
    }

    static StreamConfig cfg(String name) {
        StreamConfig c = new StreamConfig();
        c.setName(name);
        c.setTimezone("Asia/Singapore");
        c.setCountry("SG");
        return c;
    }

    static UsageRecord voice(String stream) {
        UsageRecord u = new UsageRecord();
        u.setSourceStream(stream);
        u.setSourceFile("F1");
        u.setRecordType(UmsConstants.RT_VOICE_MO);
        u.setServedMsisdn("6591000001");
        u.setStartTime(new Date());
        return u;
    }

    static List<String> totals(ControlTotals ct) {
        return List.of(ct.stream, ct.status, "in=" + ct.input, "rej=" + ct.rejected, "dup=" + ct.duplicates,
                "filt=" + ct.filtered, "held=" + ct.held, "out=" + ct.written, "fraud=" + ct.fraud,
                "dur=" + ct.totalDurationSec, "vol=" + ct.totalVolumeBytes);
    }

    static void copyInput(File from, File to) throws IOException {
        Path src = from.toPath().resolve("input");
        try (Stream<Path> s = Files.walk(src)) {
            for (Path p : (Iterable<Path>) s::iterator) {
                Path t = to.toPath().resolve("input").resolve(src.relativize(p));
                if (Files.isDirectory(p)) {
                    Files.createDirectories(t);
                } else {
                    Files.copy(p, t, StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
    }

    /** output files by name and content, the creation timestamp (name, billing header) masked */
    static Map<String, String> outputs(File dataDir) throws IOException {
        Map<String, String> m = new TreeMap<>();
        try (Stream<Path> s = Files.walk(new File(dataDir, "output").toPath())) {
            for (Path p : (Iterable<Path>) s.filter(Files::isRegularFile)::iterator) {
                String name = dataDir.toPath().relativize(p).toString().replaceAll("_\\d{14}_", "_TS_");
                String content = Files.readString(p, StandardCharsets.ISO_8859_1);
                if (name.contains("billing")) {
                    content = content.replaceFirst("^(H\\d{8})\\d{14}", "$1TS");
                }
                m.put(name, content);
            }
        }
        return m;
    }

    static List<StreamConfig> streams(File dataDir) {
        Properties p = new Properties();
        p.setProperty("ums.streams", "MSC_SG,MSC_ID,PGW_SG,SMSC_SG");
        p.setProperty("stream.MSC_SG.type", "MSC_BER");
        p.setProperty("stream.MSC_ID.type", "MSC_BER");
        p.setProperty("stream.MSC_ID.timezone", "Asia/Jakarta");
        p.setProperty("stream.MSC_ID.country", "ID");
        p.setProperty("stream.PGW_SG.type", "PGW_CSV");
        p.setProperty("stream.SMSC_SG.type", "SMSC_PIPE");
        StreamConfigLoader loader = new StreamConfigLoader();
        loader.setProperties(p);
        loader.setDataDir(dataDir.getPath());
        return loader.load();
    }

    static StreamProcessor processor(File dataDir, KafkaDedupAggregation service) throws Exception {
        SubscriberCache subs = new SubscriberCache();
        subs.setFile("refdata/subscribers.csv");
        subs.load();
        RatingZoneTable zones = new RatingZoneTable();
        zones.setFile("refdata/rating_zones.csv");
        zones.load();
        RoamingPartnerTable plmns = new RoamingPartnerTable();
        plmns.setFile("refdata/roaming_partners.csv");
        plmns.load();
        RecordEnricher enricher = new RecordEnricher();
        enricher.setSubscriberCache(subs);
        enricher.setRatingZoneTable(zones);
        enricher.setRoamingPartnerTable(plmns);
        RecordFilter filter = new RecordFilter();
        filter.setTestMsisdns("6590000001,6590000002");
        DuplicateChecker dedup = new DuplicateChecker();
        dedup.setStateFile(dataDir + "/state/dedup.ser");
        PartialCdrAggregator agg = new PartialCdrAggregator();
        agg.setStateFile(dataDir + "/state/pending.ser");
        AuditLogger audit = new AuditLogger();
        audit.setAuditDir(dataDir + "/audit");

        StreamProcessor p = new StreamProcessor();
        p.setDataDir(dataDir.getPath());
        p.setArchiveEnabled(false);
        p.setCollectorFactory(new CollectorFactory());
        p.setDecoderFactory(new DecoderFactory());
        p.setValidator(new RecordValidator());
        p.setNormalizer(new RecordNormalizer());
        p.setDuplicateChecker(dedup);
        p.setAggregator(agg);
        p.setEnricher(enricher);
        p.setFilter(filter);
        p.setFraudRule(new FraudRule());
        p.setAuditLogger(audit);
        p.setDedupService(service);
        return p;
    }

    // ------------------------------------------------------------------ stub dedup-aggregation-svc

    /** Minimal dedup-aggregation-svc: contract API + ums-core stage only (see dedup-aggregation-svc FileCoordinator). */
    private static void stubDedupSvc() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "stub-dedup-" + UUID.randomUUID());
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        c.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        DedupAggregationStage stage = new DedupAggregationStage(new DuplicateChecker(), new PartialCdrAggregator());
        Map<String, TreeMap<Integer, UsageRecord>> incoming = new HashMap<>();
        Map<String, Integer> counts = new HashMap<>();
        Deque<String> ready = new ArrayDeque<>();
        String[] open = {null};
        DedupAggregationStage.FileRun[] run = {null};
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(p, new StringSerializer(), new ByteArraySerializer());
                KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(c, new StringDeserializer(), new ByteArrayDeserializer())) {
            producer.initTransactions();
            List<TopicPartition> tps = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                tps.add(new TopicPartition(UmsTopics.USAGE_NORMALIZED, i));
                tps.add(new TopicPartition(UmsTopics.USAGE_DEDUP_MARKS, i));
            }
            consumer.assign(tps);
            consumer.seekToBeginning(tps);
            Map<String, String> keys = new HashMap<>();
            while (running.get()) {
                for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(50))) {
                    if (stubPaused) {
                        continue;
                    }
                    if (UmsTopics.USAGE_NORMALIZED.equals(r.topic())) {
                        NormalizedRecordEvent e = UmsWireCodec.USAGE_NORMALIZED.decode(r.value());
                        keys.put(e.getFileId(), r.key());
                        if (e.getRecord().getSourceStream().equals("FAIL_ME")) {
                            publish(producer, r.key(), fileEvent(e.getFileId(), 0, DedupStatus.FAILED, 0, List.of(),
                                    "stub: cannot process " + e.getRecord().getSourceFile()), List.of());
                            continue;
                        }
                        incoming.computeIfAbsent(e.getFileId(), k -> new TreeMap<>())
                                .put(e.getRecordIndex(), UsageRecordMapper.fromAvro(e.getRecord()));
                        counts.put(e.getFileId(), e.getRecordCount());
                        if (incoming.get(e.getFileId()).size() == e.getRecordCount()) {
                            ready.add(e.getFileId());
                        }
                    } else {
                        DedupMarkEvent m = UmsWireCodec.USAGE_DEDUP_MARKS.decode(r.value());
                        if (!m.getFileId().equals(open[0]) || run[0].segment() != m.getSegment()) {
                            continue;
                        }
                        boolean[] marked = run[0].mark(m.getRecordIndexes());
                        List<Boolean> l = new ArrayList<>();
                        for (boolean b : marked) l.add(b);
                        if (run[0].done()) {
                            run[0].close();
                            publish(producer, r.key(), fileEvent(open[0], m.getSegment() + 1, DedupStatus.COMMITTED, 0, l, null), List.of());
                            open[0] = null;
                        } else {
                            List<DedupAggregationStage.Result> seg = run[0].nextSegment();
                            publish(producer, r.key(), fileEvent(open[0], run[0].segment(), DedupStatus.OPEN, seg.size(), l, null),
                                    results(open[0], run[0].segment(), seg));
                        }
                    }
                }
                if (open[0] == null && !ready.isEmpty()) {
                    open[0] = ready.poll();
                    TreeMap<Integer, UsageRecord> recs = incoming.remove(open[0]);
                    int[] idx = recs.keySet().stream().mapToInt(Integer::intValue).toArray();
                    run[0] = stage.open(idx, new ArrayList<>(recs.values()));
                    List<DedupAggregationStage.Result> seg = run[0].nextSegment();
                    publish(producer, keys.get(open[0]), fileEvent(open[0], 0, DedupStatus.OPEN, seg.size(), List.of(), null),
                            results(open[0], 0, seg));
                }
            }
        } catch (Exception e) {
            if (running.get()) throw new IllegalStateException(e);
        }
    }

    static DedupFileEvent fileEvent(String fileId, int segment, DedupStatus status, int results, List<Boolean> marked, String error) {
        return DedupFileEvent.newBuilder().setFileId(fileId).setSourceStream("S").setSourceFile("F").setSegment(segment)
                .setStatus(status).setResultCount(results).setMarked(marked).setError(error).build();
    }

    static List<DedupResultEvent> results(String fileId, int segment, List<DedupAggregationStage.Result> seg) {
        List<DedupResultEvent> l = new ArrayList<>();
        // reverse order on purpose: the consumer must restore record order from recordIndex
        for (int i = seg.size() - 1; i >= 0; i--) {
            DedupAggregationStage.Result r = seg.get(i);
            l.add(DedupResultEvent.newBuilder().setFileId(fileId).setSegment(segment).setRecordIndex(r.recordIndex())
                    .setOutcome(DedupOutcome.valueOf(r.outcome().name()))
                    .setRecord(r.record() == null || r.outcome() != DedupAggregationStage.Outcome.PASS ? null
                            : UsageRecordMapper.toAvro(r.record())).build());
        }
        return l;
    }

    static void publish(KafkaProducer<String, byte[]> producer, String key, DedupFileEvent fe, List<DedupResultEvent> results) {
        producer.beginTransaction();
        // results before the file event here (the real service sends it first): order within the transaction is not part of the contract
        for (DedupResultEvent r : results) {
            send(producer, UmsWireCodec.USAGE_DEDUPED, key, UmsWireCodec.USAGE_DEDUPED.encode(r));
        }
        send(producer, UmsWireCodec.USAGE_DEDUP_FILES, key, UmsWireCodec.USAGE_DEDUP_FILES.encode(fe));
        producer.commitTransaction();
    }

    static void send(KafkaProducer<String, byte[]> producer, UmsWireCodec<?> codec, String key, byte[] value) {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(codec.topic(), key, value);
        r.headers().add(UmsTopics.HEADER_SCHEMA, codec.schemaHeader().getBytes(StandardCharsets.US_ASCII));
        producer.send(r);
    }
}

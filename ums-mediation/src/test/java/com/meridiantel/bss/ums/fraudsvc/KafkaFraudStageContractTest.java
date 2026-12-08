package com.meridiantel.bss.ums.fraudsvc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import com.meridiantel.bss.ums.TestDirs;
import com.meridiantel.bss.ums.audit.AuditLogger;
import com.meridiantel.bss.ums.avro.FraudCandidateEvent;
import com.meridiantel.bss.ums.avro.FraudFileEvent;
import com.meridiantel.bss.ums.avro.FraudVerdictEvent;
import com.meridiantel.bss.ums.avro.ScreeningStatus;
import com.meridiantel.bss.ums.collect.CollectorFactory;
import com.meridiantel.bss.ums.contract.FraudCandidateMapper;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.core.ControlTotals;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.decode.DecoderFactory;
import com.meridiantel.bss.ums.engine.StreamProcessor;
import com.meridiantel.bss.ums.process.DuplicateChecker;
import com.meridiantel.bss.ums.process.FmsFeedRecord;
import com.meridiantel.bss.ums.process.FraudRule;
import com.meridiantel.bss.ums.process.FraudStage;
import com.meridiantel.bss.ums.process.LocalFraudStage;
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
 * Consumer-side contract of ums.fraud.mode=kafka. A stub fraud-svc built only from the
 * ums-contracts API (Avro events, read_committed, verdicts in a transaction - published in reverse
 * order to check that UMS restores candidate order, SCREENED on usage.fraud.files after the last
 * one) screens the candidates. The golden-master
 * input (SampleCdrGenerator, generated for today's clock: the validator rejects records older than
 * 90 days) run through StreamProcessor with KafkaFraudStage must give the same FMS feeds, control
 * totals and DWH feeds as with the in-process stage; a FAILED event must fail the file at once. fraud-svc's FraudServiceContractTest checks the
 * producer side against the golden FMS feeds.
 */
public class KafkaFraudStageContractTest {

    static File samples;
    static final String[][] STREAMS = {
        {"MSC_SG", "MSC_BER", "Asia/Singapore", "SG"},
        {"MSC_ID", "MSC_BER", "Asia/Jakarta", "ID"},
        {"PGW_SG", "PGW_CSV", "Asia/Singapore", "SG"},
        {"SMSC_SG", "SMSC_PIPE", "Asia/Singapore", "SG"},
    };

    static EmbeddedKafkaBroker broker;
    static Thread stub;
    static final AtomicBoolean running = new AtomicBoolean(true);
    /** when set, the stub drops candidates (fraud-svc down) */
    static volatile boolean stubPaused;
    /** when set, the stub cannot decode candidates: FAILED, as fraud-svc does */
    static volatile boolean stubFailing;

    private final List<File> dirs = new ArrayList<>();

    @BeforeAll
    public static void start() throws Exception {
        broker = new EmbeddedKafkaKraftBroker(1, 3)
                .brokerProperties(Map.of("transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1", "offsets.topic.replication.factor", "1"));
        broker.afterPropertiesSet();
        try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", broker.getBrokersAsString()))) {
            admin.createTopics(List.of(new NewTopic(UmsTopics.USAGE_FRAUD_CANDIDATES, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_FRAUD, 3, (short) 1),
                    new NewTopic(UmsTopics.USAGE_FRAUD_FILES, 3, (short) 1))).all().get();
        }
        samples = Files.createTempDirectory("ums-fraud-samples").toFile();
        new SampleCdrGenerator(samples.getPath()).generateAll();
        stub = new Thread(KafkaFraudStageContractTest::stubFraudSvc, "stub-fraud-svc");
        stub.setDaemon(true);
        stub.start();
    }

    @AfterAll
    public static void stop() throws Exception {
        running.set(false);
        stub.join(5000);
        broker.destroy();
        TestDirs.delete(samples);
    }

    @AfterEach
    public void cleanUp() {
        stubPaused = false;
        stubFailing = false;
        dirs.forEach(TestDirs::delete);
    }

    @Test
    public void goldenInputGivesTheSameFraudFeedAsTheInProcessStage() throws Exception {
        File local = run(new LocalFraudStage(new FraudRule()));
        List<ControlTotals> localCt = lastTotals;
        File kafka;
        try (KafkaFraudStage stage = new KafkaFraudStage(broker.getBrokersAsString(), Duration.ofSeconds(60))) {
            kafka = run(stage);
        }
        List<ControlTotals> kafkaCt = lastTotals;

        assertEquals(5, kafkaCt.size(), "sample input files");
        int fraud = 0;
        for (int i = 0; i < localCt.size(); i++) {
            ControlTotals l = localCt.get(i);
            ControlTotals k = kafkaCt.get(i);
            assertEquals("OK", k.status, k.toString());
            assertEquals(l.fileName, k.fileName);
            assertEquals(l.fraud, k.fraud, k.fileName + " fraud");
            assertEquals(l.written, k.written, k.fileName + " written");
            assertEquals(l.rejected, k.rejected, k.fileName + " rejected");
            fraud += k.fraud;
        }
        assertEquals(3, fraud, "suspicious records in the sample input");
        assertEquals(contents(new File(local, "output/fraud")), contents(new File(kafka, "output/fraud")));
        assertEquals(contents(new File(local, "output/dwh")), contents(new File(kafka, "output/dwh")));
    }

    @Test
    public void noVerdictWithinTheTimeoutFailsTheFile() throws Exception {
        stubPaused = true;
        try (KafkaFraudStage stage = new KafkaFraudStage(broker.getBrokersAsString(), Duration.ofSeconds(3))) {
            File dataDir = newDir();
            StreamProcessor p = processor(dataDir, stage);
            File in = new File(samples, "input/MSC_SG").listFiles()[0];
            File f = copy(in, new File(dataDir, "input/MSC_SG"));
            ControlTotals ct = p.processFile(cfg(STREAMS[0]), f);
            assertTrue(ct.status.startsWith("ERROR: fraud-svc did not screen " + f.getName() + " within PT3S"), ct.status);
            assertEquals(0, ct.fraud);
            assertTrue(new File(dataDir, "error/MSC_SG/" + f.getName()).isFile(), "file moved to error/");
        }
    }

    @Test
    public void failedScreeningFailsTheFileWithoutWaitingForTheTimeout() throws Exception {
        stubFailing = true;
        try (KafkaFraudStage stage = new KafkaFraudStage(broker.getBrokersAsString(), Duration.ofSeconds(120))) {
            File dataDir = newDir();
            StreamProcessor p = processor(dataDir, stage);
            File in = new File(samples, "input/MSC_SG").listFiles()[0];
            File f = copy(in, new File(dataDir, "input/MSC_SG"));
            long t0 = System.nanoTime();
            ControlTotals ct = p.processFile(cfg(STREAMS[0]), f);
            long ms = Duration.ofNanos(System.nanoTime() - t0).toMillis();
            assertEquals("ERROR: fraud-svc failed " + f.getName() + ": candidate cannot be decoded", ct.status);
            assertTrue(ms < 30000, "failed after " + ms + " ms, not at once (timeout 120s)");
            assertEquals(0, ct.fraud);
            assertTrue(new File(dataDir, "error/MSC_SG/" + f.getName()).isFile(), "file moved to error/");
        }
    }

    @Test
    public void fileWithoutCandidatesNeedsNoFraudSvc() throws Exception {
        try (KafkaFraudStage stage = new KafkaFraudStage("localhost:1", Duration.ofSeconds(1))) {
            FraudStage.Screening s = stage.open(cfg(STREAMS[0]), "empty.ber", null, new ControlTotals());
            s.complete();
        }
    }

    private List<ControlTotals> lastTotals;

    private File run(FraudStage stage) throws Exception {
        File dataDir = newDir();
        StreamProcessor p = processor(dataDir, stage);
        lastTotals = new ArrayList<>();
        for (String[] s : STREAMS) {
            File[] files = new File(samples, "input/" + s[0]).listFiles();
            Arrays.sort(files);
            for (File in : files) {
                lastTotals.add(p.processFile(cfg(s), copy(in, new File(dataDir, "input/" + s[0]))));
            }
        }
        return dataDir;
    }

    private File newDir() throws Exception {
        File d = Files.createTempDirectory("ums-fraud-contract").toFile();
        dirs.add(d);
        return d;
    }

    private static File copy(File in, File dir) throws Exception {
        dir.mkdirs();
        File f = new File(dir, in.getName());
        Files.copy(in.toPath(), f.toPath(), StandardCopyOption.REPLACE_EXISTING);
        return f;
    }

    /** every line of every file of the directory, files in name order (names carry the run's clock) */
    private static List<String> contents(File dir) throws Exception {
        List<String> l = new ArrayList<>();
        File[] files = dir.listFiles();
        if (files == null) return l;
        Arrays.sort(files);
        for (File f : files) {
            l.addAll(Files.readAllLines(f.toPath(), StandardCharsets.ISO_8859_1));
        }
        return l;
    }

    static StreamConfig cfg(String[] s) {
        StreamConfig c = new StreamConfig();
        c.setName(s[0]);
        c.setType(s[1]);
        c.setTimezone(s[2]);
        c.setCountry(s[3]);
        return c;
    }

    private static StreamProcessor processor(File dataDir, FraudStage stage) throws Exception {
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
        enricher.setPeakStartHour(8);
        enricher.setPeakEndHour(20);
        RecordFilter filter = new RecordFilter();
        filter.setTestMsisdns("6590000001,6590000002,639170000001");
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
        p.setFraudStage(stage);
        p.setAuditLogger(audit);
        return p;
    }

    /**
     * fraud-svc as specified by ums-contracts: FraudRule + FmsFeedRecord, one verdict per candidate,
     * SCREENED after the last one; when failing, FAILED for the screening named by the header.
     */
    private static void stubFraudSvc() {
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        cp.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        pp.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "stub-fraud-svc-" + UUID.randomUUID());
        FraudRule rule = new FraudRule();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(cp, new StringDeserializer(), new ByteArrayDeserializer());
             KafkaProducer<String, byte[]> producer = new KafkaProducer<>(pp, new StringSerializer(), new ByteArraySerializer())) {
            List<TopicPartition> tps = new ArrayList<>();
            for (PartitionInfo pi : consumer.partitionsFor(UmsTopics.USAGE_FRAUD_CANDIDATES)) {
                tps.add(new TopicPartition(pi.topic(), pi.partition()));
            }
            consumer.assign(tps);
            consumer.seekToBeginning(tps);
            producer.initTransactions();
            while (running.get()) {
                List<ProducerRecord<String, byte[]>> out = new ArrayList<>();
                java.util.Set<String> failed = new java.util.HashSet<>();
                for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(100))) {
                    if (stubPaused) continue;
                    if (stubFailing) {
                        String id = new String(r.headers().lastHeader(UmsTopics.HEADER_SCREENING_ID).value(), StandardCharsets.UTF_8);
                        String[] k = r.key().split("/", 2);
                        if (failed.add(id)) {
                            out.add(new ProducerRecord<>(UmsTopics.USAGE_FRAUD_FILES, r.key(), UmsWireCodec.USAGE_FRAUD_FILES.encode(
                                    FraudFileEvent.newBuilder().setScreeningId(id).setSourceStream(k[0]).setSourceFile(k[1])
                                            .setStatus(ScreeningStatus.FAILED).setError("candidate cannot be decoded")
                                            .setFileRecordCount(0).build())));
                        }
                        continue;
                    }
                    FraudCandidateEvent c = UmsWireCodec.USAGE_FRAUD_CANDIDATES.decode(r.value());
                    UsageRecord u = FraudCandidateMapper.fromAvro(c);
                    boolean suspicious = rule.isSuspicious(u);
                    FraudVerdictEvent v = FraudVerdictEvent.newBuilder().setScreeningId(c.getScreeningId())
                            .setRecordIndex(c.getRecordIndex()).setFileRecordCount(c.getFileRecordCount())
                            .setSourceStream(u.getSourceStream()).setSourceFile(u.getSourceFile())
                            .setSuspicious(suspicious).setFmsRecord(suspicious ? FmsFeedRecord.format(u) : null).build();
                    out.add(0, new ProducerRecord<>(UmsTopics.USAGE_FRAUD, r.key(), UmsWireCodec.USAGE_FRAUD.encode(v)));
                    if (c.getRecordIndex() == c.getFileRecordCount() - 1) {
                        out.add(0, new ProducerRecord<>(UmsTopics.USAGE_FRAUD_FILES, r.key(), UmsWireCodec.USAGE_FRAUD_FILES.encode(
                                FraudFileEvent.newBuilder().setScreeningId(c.getScreeningId()).setSourceStream(u.getSourceStream())
                                        .setSourceFile(u.getSourceFile()).setStatus(ScreeningStatus.SCREENED)
                                        .setFileRecordCount(c.getFileRecordCount()).build())));
                    }
                }
                if (!out.isEmpty()) {
                    producer.beginTransaction();
                    out.forEach(producer::send);
                    producer.commitTransaction();
                }
            }
        }
    }
}

package com.meridiantel.bss.ums.svc.dedup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.function.Predicate;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.meridiantel.bss.ums.avro.DedupFileEvent;
import com.meridiantel.bss.ums.avro.DedupStatus;
import com.meridiantel.bss.ums.contract.SchemaVersions;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.core.UmsConstants;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.DuplicateChecker;
import com.meridiantel.bss.ums.process.PartialCdrAggregator;

/**
 * Producer-side contract of dedup-aggregation-svc, against an embedded broker: golden-master input
 * sent through the running service (usage.normalized -&gt; usage.deduped / usage.dedup.files,
 * usage.dedup.marks) gives exactly the outcome of the in-process chain (what ums-mediation does with
 * ums.dedup.mode=local): same duplicates, held partials, aggregated sessions (RA-2024-031), UMS-301
 * recycled rejects, and the same dedup.ser / pending.ser.
 */
@SpringBootTest(properties = {"dedup.open-file-timeout=3s", "dedup.poll-timeout=50ms", "logging.level.org.apache.kafka=WARN"})
@EmbeddedKafka(partitions = 3, brokerProperties = {
        "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1",
        "offsets.topic.replication.factor=1" })
public class DedupAggregationServiceContractTest {

    static final Path STATE;

    static {
        try {
            STATE = Files.createTempDirectory("dedup-state");
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("dedup.state-dir", STATE::toString);
        r.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers"));
    }

    @Autowired
    EmbeddedKafkaBroker broker;

    private StageClient client;

    @BeforeEach
    public void connect() {
        client = new StageClient(broker.getBrokersAsString());
    }

    @AfterEach
    public void close() {
        client.close();
    }

    @Test
    public void goldenInputGivesTheInProcessOutcome() throws Exception {
        List<List<UsageRecord>> golden = StageContract.goldenFiles();
        assertEquals(5, golden.size(), "golden input files");
        // day 1: every 4th record rejected by enrichment (R10/R20); day 2: ops recycles every file (UMS-301);
        // then a file that repeats its own records (segments)
        List<List<UsageRecord>> run = new ArrayList<>();
        List<Predicate<UsageRecord>> rejected = new ArrayList<>();
        for (List<UsageRecord> f : golden) {
            run.add(f);
            rejected.add(u -> u.getSourcePosition() % 4 == 3);
        }
        for (List<UsageRecord> f : golden) {
            run.add(f);
            rejected.add(u -> false);
        }
        List<UsageRecord> repeats = new ArrayList<>(golden.get(4));
        repeats.addAll(golden.get(4).subList(0, 3));
        repeats.addAll(golden.get(4).subList(0, 2));
        run.add(repeats);
        rejected.add(u -> false);

        DuplicateChecker d = new DuplicateChecker();
        PartialCdrAggregator a = new PartialCdrAggregator();
        int out = 0, dup = 0, held = 0, rej = 0, segmented = 0;
        boolean longSession = false;
        for (int i = 0; i < run.size(); i++) {
            List<String> expected = StageContract.inProcess(d, a, StageContract.copy(run.get(i)), rejected.get(i));
            StageClient.FileOutcome actual = client.process(StageContract.copy(run.get(i)), rejected.get(i));
            UsageRecord first = run.get(i).get(0);
            assertEquals(expected, actual.outcomes(), "file #" + i + " " + first.getSourceStream() + "/" + first.getSourceFile());
            DedupFileEvent last = actual.events().get(actual.events().size() - 1);
            assertEquals(DedupStatus.COMMITTED, last.getStatus());
            assertEquals(actual.events().size() - 1, last.getSegment());
            if (actual.events().size() > 2) segmented++;
            for (String s : expected) {
                if (s.startsWith("OUT")) out++;
                else if (s.startsWith("REJ")) rej++;
                else if (s.equals("HELD")) held++;
                else dup++;
                longSession |= s.startsWith("OUT") && s.contains("\"chargingId\": \"10002\"") && s.contains("\"volumeBytes\": 2516582400");
            }
        }
        assertTrue(out > 25 && dup > 40 && held > 0 && rej > 5, "out=" + out + " dup=" + dup + " held=" + held + " rej=" + rej);
        assertTrue(longSession, "RA-2024-031: charging id 10002 aggregated to 2516582400 bytes");
        assertTrue(segmented >= 1, "the repeating file needs more than one segment");

        // messages: key <stream>/<file>, schema header, results in the transaction of their segment
        for (ConsumerRecord<String, byte[]> r : client.raw) {
            assertEquals(SchemaVersions.header(r.topic()),
                    new String(r.headers().lastHeader(UmsTopics.HEADER_SCHEMA).value(), StandardCharsets.US_ASCII));
            assertTrue(r.key().matches("(MSC_SG|MSC_ID|PGW_SG|SMSC_SG)/.+"), r.key());
        }

        // the service's dedup.ser / pending.ser are the in-process state
        DuplicateChecker saved = new DuplicateChecker();
        saved.setStateFile(new File(STATE.toFile(), "dedup.ser").getPath());
        saved.load();
        PartialCdrAggregator savedA = new PartialCdrAggregator();
        savedA.setStateFile(new File(STATE.toFile(), "pending.ser").getPath());
        savedA.load();
        assertTrue(saved.size() >= d.size());
        for (List<UsageRecord> f : run) {
            for (UsageRecord u : f) {
                assertEquals(d.contains(d.keyOf(u)), saved.contains(saved.keyOf(u)), d.keyOf(u));
                String sk = PartialCdrAggregator.sessionKey(u);
                assertEquals(parts(a.session(sk)), parts(savedA.session(sk)), sk);
            }
        }
    }

    @Test
    public void fileWithoutMarksIsRolledBack() {
        List<UsageRecord> recs = List.of(partial("990001", 1, false), voice("6599000001"));
        String fileId = client.send(StageContract.copy(recs));
        assertEquals(DedupStatus.OPEN, client.await(fileId, 0, Duration.ofSeconds(30)).getStatus());
        DedupFileEvent failed = client.await(fileId, 1, Duration.ofSeconds(30));
        assertEquals(DedupStatus.FAILED, failed.getStatus());
        assertTrue(failed.getError().startsWith("no marks for segment 0"), failed.getError());

        // nothing was kept: the held partial and the call are new again
        StageClient.FileOutcome again = client.process(StageContract.copy(recs), u -> false);
        assertEquals("HELD", again.outcomes().get(0));
        assertTrue(again.outcomes().get(1).startsWith("OUT"), again.outcomes().get(1));
    }

    @Test
    public void redeliveredMarksAreAnsweredFromTheJournal() {
        List<UsageRecord> recs = List.of(voice("6599000002"), voice("6599000003"));
        String key = UmsTopics.key("MSC_SG", "F2");
        recs.forEach(u -> u.setSourceFile("F2"));
        String fileId = client.send(StageContract.copy(recs));
        assertEquals(2, client.results(fileId, 0, 2, Duration.ofSeconds(30)).size());
        client.mark(fileId, key, 0, List.of(0, 1));
        DedupFileEvent committed = client.await(fileId, 1, Duration.ofSeconds(30));
        assertEquals(DedupStatus.COMMITTED, committed.getStatus());
        assertEquals(List.of(true, true), committed.getMarked());

        int before = client.raw.size();
        client.mark(fileId, key, 0, List.of(0, 1));
        long deadline = System.currentTimeMillis() + 30000;
        while (client.raw.size() == before && System.currentTimeMillis() < deadline) {
            client.poll();
        }
        assertEquals(before + 1, client.raw.size(), "one replayed usage.dedup.files event");
        StageClient.FileOutcome again = client.process(StageContract.copy(recs), u -> false);
        assertEquals(List.of("DUP", "DUP"), again.outcomes());
    }

    static List<String> parts(List<UsageRecord> l) {
        List<String> s = new ArrayList<>();
        if (l != null) l.forEach(u -> s.add(StageContract.describe(u)));
        return s;
    }

    static UsageRecord voice(String msisdn) {
        UsageRecord u = new UsageRecord();
        u.setSourceStream("MSC_SG");
        u.setSourceFile("F1");
        u.setRecordType(UmsConstants.RT_VOICE_MO);
        u.setServedMsisdn(msisdn);
        u.setOtherParty("6580000000");
        u.setStartTime(new Date(1749900000000L));
        u.setDurationSec(60);
        u.setNodeId("N1");
        return u;
    }

    static UsageRecord partial(String chargingId, int seq, boolean fin) {
        UsageRecord u = new UsageRecord();
        u.setSourceStream("PGW_SG");
        u.setSourceFile("F1");
        u.setRecordType(UmsConstants.RT_DATA);
        u.setServedMsisdn("6599000009");
        u.setChargingId(chargingId);
        u.setPartialSeq(seq);
        u.setPartialFinal(fin);
        u.setVolumeBytes(1000);
        u.setStartTime(new Date(1749900000000L));
        return u;
    }
}

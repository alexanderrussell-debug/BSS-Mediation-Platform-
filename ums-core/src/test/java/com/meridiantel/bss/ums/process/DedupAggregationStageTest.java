package com.meridiantel.bss.ums.process;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Random;
import java.util.function.Predicate;

import org.junit.jupiter.api.Test;

import com.meridiantel.bss.ums.core.UmsConstants;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.DedupAggregationStage.FileRun;
import com.meridiantel.bss.ums.process.DedupAggregationStage.Outcome;
import com.meridiantel.bss.ums.process.DedupAggregationStage.Result;

/**
 * The segmented stage gives exactly the outcome of the in-process chain of StreamProcessor
 * (isDuplicate, aggregate, markProcessed of held partials, enrich, markProcessed).
 */
public class DedupAggregationStageTest {

    static final String REJECTED = "6591999999";

    /** compact record spec: kind, msisdn, a, b, c */
    record Spec(char kind, String msisdn, int a, int b, boolean fin, long volume) {
        UsageRecord build(int pos) {
            UsageRecord u = new UsageRecord();
            u.setSourceFile("F");
            u.setSourcePosition(pos);
            u.setServedMsisdn(msisdn);
            u.setNodeId("N1");
            if (kind == 'D') {
                u.setSourceStream("PGW_SG");
                u.setRecordType(UmsConstants.RT_DATA);
                u.setChargingId("100" + a);
                u.setPartialSeq(b);
                u.setPartialFinal(fin);
                u.setVolumeBytes(volume);
                u.setDurationSec(60);
                u.setStartTime(new Date(1749900000000L + b * 1000L));
            } else {
                u.setSourceStream("MSC_SG");
                u.setRecordType(kind == 'S' ? UmsConstants.RT_SMS_MO : "VMO");
                u.setOtherParty("6580000" + b);
                u.setStartTime(new Date(1749900000000L + a * 1000L));
                u.setDurationSec(b * 10);
            }
            return u;
        }
    }

    static String describe(UsageRecord u) {
        return u.getRecordType() + "/" + u.getServedMsisdn() + "/" + u.getChargingId() + "/" + u.getPartialSeq() + "/"
                + u.getStartTime().getTime() + "/" + u.getDurationSec() + "/" + u.getVolumeBytes() + "/" + u.getPartialCount()
                + "/" + u.getSourcePosition();
    }

    /** StreamProcessor.processFile, without validation (done before) and after enrichment. */
    static List<String> inProcess(DuplicateChecker d, PartialCdrAggregator a, List<UsageRecord> recs, Predicate<UsageRecord> rejected) {
        List<String> out = new ArrayList<>();
        for (UsageRecord u : recs) {
            if (d.isDuplicate(u)) {
                out.add("DUP");
                continue;
            }
            if (UmsConstants.RT_DATA.equals(u.getRecordType())) {
                UsageRecord session = a.add(u);
                if (session == null) {
                    d.markProcessed(u);
                    out.add("HELD");
                    continue;
                }
                u = session;
            }
            if (rejected.test(u)) {
                out.add("REJ " + describe(u));
                continue;
            }
            if (!d.markProcessed(u)) {
                out.add("DUP");
                continue;
            }
            out.add("OUT " + describe(u));
        }
        return out;
    }

    /** the same through the stage: segments, enrichment of PASS records, marks */
    static List<String> staged(DedupAggregationStage s, List<UsageRecord> recs, Predicate<UsageRecord> rejected, int[] segments) {
        int[] idx = new int[recs.size()];
        for (int i = 0; i < idx.length; i++) idx[i] = i * 2 + 1;
        FileRun run = s.open(idx, recs);
        String[] out = new String[recs.size()];
        do {
            List<Result> seg = run.nextSegment();
            List<Integer> enriched = new ArrayList<>();
            List<UsageRecord> enrichedRecs = new ArrayList<>();
            for (Result r : seg) {
                int i = (r.recordIndex() - 1) / 2;
                if (r.outcome() == Outcome.DUPLICATE) {
                    out[i] = "DUP";
                } else if (r.outcome() == Outcome.HELD) {
                    out[i] = "HELD";
                } else if (rejected.test(r.record())) {
                    out[i] = "REJ " + describe(r.record());
                } else {
                    enriched.add(r.recordIndex());
                    enrichedRecs.add(r.record());
                }
            }
            boolean[] marked = run.mark(enriched);
            for (int j = 0; j < marked.length; j++) {
                out[(enriched.get(j) - 1) / 2] = marked[j] ? "OUT " + describe(enrichedRecs.get(j)) : "DUP";
            }
            segments[0]++;
        } while (!run.done());
        run.delta();
        run.close();
        return List.of(out);
    }

    static List<UsageRecord> build(List<Spec> specs) {
        List<UsageRecord> l = new ArrayList<>();
        for (int i = 0; i < specs.size(); i++) l.add(specs.get(i).build(i));
        return l;
    }

    static Spec randomSpec(Random r) {
        String msisdn = r.nextInt(5) == 0 ? REJECTED : "659100000" + r.nextInt(2);
        switch (r.nextInt(3)) {
            case 0:
                int seq = 1 + r.nextInt(3);
                long vol = r.nextInt(4) == 0 ? 1258291200L : 1000 + r.nextInt(1000); // RA-2024-031: > 2 GB sessions
                return new Spec('D', msisdn, r.nextInt(3), seq, seq == 3 || r.nextInt(5) == 0, vol);
            case 1:
                return new Spec('S', msisdn, r.nextInt(3), r.nextInt(2), true, 0);
            default:
                return new Spec('V', msisdn, r.nextInt(3), r.nextInt(2), true, 0);
        }
    }

    static void assertSameState(DuplicateChecker d1, PartialCdrAggregator a1, DuplicateChecker d2, PartialCdrAggregator a2, List<UsageRecord> universe) {
        assertEquals(d1.size(), d2.size(), "dedup keys");
        assertEquals(a1.pendingSessions(), a2.pendingSessions(), "pending sessions");
        for (UsageRecord u : universe) {
            String k = d1.keyOf(u);
            assertEquals(d1.contains(k), d2.contains(k), k);
            String sk = PartialCdrAggregator.sessionKey(u);
            assertEquals(describeAll(a1.session(sk)), describeAll(a2.session(sk)), sk);
        }
    }

    static List<String> describeAll(List<UsageRecord> l) {
        if (l == null) return null;
        List<String> s = new ArrayList<>();
        for (UsageRecord u : l) s.add(describe(u));
        return s;
    }

    @Test
    public void randomFilesGiveTheInProcessOutcome() {
        Random r = new Random(301);
        int multiSegment = 0;
        for (int iter = 0; iter < 400; iter++) {
            DuplicateChecker d1 = new DuplicateChecker(), d2 = new DuplicateChecker();
            PartialCdrAggregator a1 = new PartialCdrAggregator(), a2 = new PartialCdrAggregator();
            DedupAggregationStage stage = new DedupAggregationStage(d2, a2);
            List<UsageRecord> universe = new ArrayList<>();
            for (int file = 0; file < 4; file++) {
                List<Spec> specs = new ArrayList<>();
                int n = 1 + r.nextInt(14);
                for (int i = 0; i < n; i++) specs.add(randomSpec(r));
                // UMS-301: the subscriber is loaded from the third file on, recycled records pass
                int f = file;
                Predicate<UsageRecord> rejected = u -> f < 2 && REJECTED.equals(u.getServedMsisdn());
                int[] segments = {0};
                List<String> expected = inProcess(d1, a1, build(specs), rejected);
                List<String> actual = staged(stage, build(specs), rejected, segments);
                assertEquals(expected, actual, "iteration " + iter + " file " + file + " " + specs);
                if (segments[0] > 1) multiSegment++;
                universe.addAll(build(specs));
            }
            assertSameState(d1, a1, d2, a2, universe);
        }
        assertTrue(multiSegment > 100, "repeated keys inside a file exercised: " + multiSegment);
    }

    @Test
    public void repeatedKeyInAFileStartsANewSegment() {
        DedupAggregationStage s = new DedupAggregationStage(new DuplicateChecker(), new PartialCdrAggregator());
        Spec call = new Spec('V', "6591000000", 1, 1, true, 0);
        Spec other = new Spec('V', "6591000001", 1, 1, true, 0);
        FileRun run = s.open(new int[] {0, 1, 2}, build(List.of(call, other, call)));
        List<Result> seg0 = run.nextSegment();
        assertEquals(2, seg0.size());
        assertThrows(IllegalStateException.class, run::nextSegment);
        assertTrue(run.mark(List.of(0, 1))[0]);
        List<Result> seg1 = run.nextSegment();
        assertEquals(List.of(new Result(2, Outcome.DUPLICATE, seg1.get(0).record())), seg1);
        assertEquals(0, run.mark(List.of()).length);
        assertTrue(run.done());
    }

    @Test
    public void ums301RecordRejectedByEnrichmentIsNotRegistered() {
        DuplicateChecker d = new DuplicateChecker();
        DedupAggregationStage s = new DedupAggregationStage(d, new PartialCdrAggregator());
        List<UsageRecord> recs = build(List.of(new Spec('V', REJECTED, 1, 1, true, 0)));
        FileRun run = s.open(new int[] {0}, recs);
        assertEquals(Outcome.PASS, run.nextSegment().get(0).outcome());
        run.mark(List.of()); // R10
        run.delta();
        assertEquals(0, d.size());
        FileRun recycled = s.open(new int[] {0}, build(List.of(new Spec('V', REJECTED, 1, 1, true, 0))));
        assertEquals(Outcome.PASS, recycled.nextSegment().get(0).outcome());
        assertTrue(recycled.mark(List.of(0))[0]);
        assertEquals(1, d.size());
    }

    @Test
    public void ra2024031LongVolumeAggregates() {
        PartialCdrAggregator a = new PartialCdrAggregator();
        DedupAggregationStage s = new DedupAggregationStage(new DuplicateChecker(), a);
        List<Spec> parts = List.of(new Spec('D', "6591000000", 2, 1, false, 1258291200L),
                new Spec('D', "6591000000", 2, 2, true, 1258291200L));
        FileRun run = s.open(new int[] {0, 1}, build(parts));
        List<Result> seg = run.nextSegment();
        assertEquals(Outcome.HELD, seg.get(0).outcome());
        assertEquals(2516582400L, seg.get(1).record().getVolumeBytes());
        assertEquals(2, seg.get(1).record().getPartialCount());
        run.mark(List.of(1));
        assertEquals(0, a.pendingSessions());
    }

    @Test
    public void rollbackUndoesTheRunAndDeltaReplaysIt() {
        Random r = new Random(7);
        for (int iter = 0; iter < 200; iter++) {
            DuplicateChecker base = new DuplicateChecker(), copy = new DuplicateChecker();
            PartialCdrAggregator baseA = new PartialCdrAggregator(), copyA = new PartialCdrAggregator();
            DedupAggregationStage stage = new DedupAggregationStage(base, baseA);
            DedupAggregationStage copyStage = new DedupAggregationStage(copy, copyA);
            List<Spec> first = new ArrayList<>();
            for (int i = 0; i < 8; i++) first.add(randomSpec(r));
            staged(stage, build(first), u -> false, new int[1]);
            staged(copyStage, build(first), u -> false, new int[1]);

            List<Spec> second = new ArrayList<>();
            for (int i = 0; i < 10; i++) second.add(randomSpec(r));
            List<UsageRecord> universe = build(first);
            universe.addAll(build(second));

            int[] idx = new int[second.size()];
            for (int i = 0; i < idx.length; i++) idx[i] = i;
            FileRun abandoned = stage.open(idx, build(second));
            List<Integer> all = new ArrayList<>();
            for (Result res : abandoned.nextSegment()) if (res.outcome() == Outcome.PASS) all.add(res.recordIndex());
            abandoned.mark(all);
            abandoned.rollback();
            assertSameState(base, baseA, copy, copyA, universe);

            FileRun run = stage.open(idx, build(second));
            do {
                List<Integer> ok = new ArrayList<>();
                for (Result res : run.nextSegment()) if (res.outcome() == Outcome.PASS) ok.add(res.recordIndex());
                run.mark(ok);
            } while (!run.done());
            DedupAggregationStage.Delta delta = run.delta();
            run.close();
            run.rollback(); // no-op once committed
            copyStage.apply(delta);
            copyStage.apply(delta);
            assertSameState(base, baseA, copy, copyA, universe);
        }
    }

    @Test
    public void markOnlyAcceptsPassRecordsOfTheSegment() {
        DedupAggregationStage s = new DedupAggregationStage(new DuplicateChecker(), new PartialCdrAggregator());
        FileRun run = s.open(new int[] {4}, build(List.of(new Spec('D', "6591000000", 1, 1, false, 10))));
        assertEquals(Outcome.HELD, run.nextSegment().get(0).outcome());
        assertThrows(IllegalArgumentException.class, () -> run.mark(List.of(4)));
        assertFalse(run.done());
    }
}

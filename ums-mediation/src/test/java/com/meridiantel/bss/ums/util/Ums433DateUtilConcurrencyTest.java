package com.meridiantel.bss.ums.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.TimeZone;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import com.meridiantel.bss.ums.RegressionTests;

/**
 * UMS-433: intermittent R00/R02 rejects on MSC streams in the busy hour ("Unparseable date",
 * dates in 2002).
 * <p>
 * Root cause: {@code DateUtil} caches ONE {@link SimpleDateFormat} per pattern, shared by all
 * stream threads, and calls {@code setTimeZone} on it per call. {@code SimpleDateFormat} is not
 * thread-safe, so concurrent parse/format calls corrupt each other's Calendar state.
 * <p>
 * PROBABILISTIC: this test hammers the shared formatter from 8 threads x 50,000 iterations
 * (each a format and a parse) under two time zones. On a multi-core machine the race is hit
 * essentially every run; on a single CPU it may (rarely) pass on broken code. It can never fail
 * on a correct (thread-safe) implementation.
 */
@Tag(RegressionTests.TAG)
public class Ums433DateUtilConcurrencyTest {

    private static final String PATTERN = "yyyyMMddHHmmss";
    private static final String[] ZONES = { "Asia/Singapore", "Asia/Jakarta" };
    private static final int THREADS = 8;
    private static final int ITERATIONS = 50000;
    private static final long BASE_MS = 1749952800000L; // 2025-06-15 02:00:00 UTC

    @Test
    public void testConcurrentParseAndFormatAcrossTimezones() throws Exception {
        final AtomicLong failures = new AtomicLong();
        final List samples = Collections.synchronizedList(new ArrayList());
        final CountDownLatch start = new CountDownLatch(1);
        List threads = new ArrayList();

        for (int t = 0; t < THREADS; t++) {
            final String tz = ZONES[t % ZONES.length];
            final int offset = t;
            Thread th = new Thread(new Runnable() {
                public void run() {
                    SimpleDateFormat own = new SimpleDateFormat(PATTERN);
                    own.setLenient(false);
                    own.setTimeZone(TimeZone.getTimeZone(tz));
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        return;
                    }
                    for (int i = 0; i < ITERATIONS; i++) {
                        Date d = new Date(BASE_MS + (i * 7919L + offset * 104729L) * 1000L);
                        String expected = own.format(d);
                        try {
                            String formatted = DateUtil.format(d, PATTERN, tz);
                            if (!expected.equals(formatted)) {
                                fail("format " + tz + " " + d.getTime() + ": expected " + expected + " got " + formatted);
                            }
                            Date parsed = DateUtil.parse(expected, PATTERN, tz);
                            if (parsed.getTime() != d.getTime()) {
                                fail("parse " + tz + " " + expected + ": expected " + d.getTime() + " got " + parsed.getTime()
                                        + " (" + own.format(parsed) + ")");
                            }
                        } catch (Exception e) {
                            fail(tz + " " + expected + ": " + e);
                        }
                    }
                }

                private void fail(String msg) {
                    if (failures.incrementAndGet() <= 10) {
                        samples.add(msg);
                    }
                }
            }, "ums433-" + t);
            th.start();
            threads.add(th);
        }
        start.countDown();
        for (int i = 0; i < threads.size(); i++) {
            Thread th = (Thread) threads.get(i);
            th.join(120000L);
            assertFalse(th.isAlive(), "UMS-433: worker " + th.getName() + " did not finish within 120 s");
        }

        assertEquals(0L, failures.get(), "UMS-433: " + failures.get() + " of " + (2L * THREADS * ITERATIONS)
                + " concurrent DateUtil calls returned a wrong result or threw (shared SimpleDateFormat). First failures: "
                + samples);
    }
}

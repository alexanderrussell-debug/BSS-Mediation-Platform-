package com.meridiantel.bss.ums.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.TimeZone;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import com.meridiantel.bss.ums.RegressionTests;

/**
 * RA-2025-007: Makassar call times on itemised bills are one hour off.
 * <p>
 * Root cause: {@code DateUtil}'s formatter cache is keyed on the pattern only. The cached
 * {@link SimpleDateFormat} gets its time zone set per call, so the zone is last-writer-wins: if
 * another thread sets Asia/Jakarta (WIB, +07) between this thread setting Asia/Makassar (WITA,
 * +08) and formatting, the Makassar time is rendered in Jakarta time - one hour early.
 * <p>
 * DETERMINISTIC: instead of hoping for the race, the Makassar thread formats a {@link Date}
 * subclass whose {@code getTime()} (called by {@code SimpleDateFormat.format} after the time
 * zone has been set, before the calendar fields are computed) hands control to the Jakarta
 * thread and waits until it has finished its own {@code DateUtil.format}. That reproduces the
 * exact interleaving on every run. A thread-safe implementation is unaffected (and if it locks,
 * the hand-off simply times out and the test still passes).
 */
@Tag(RegressionTests.TAG)
public class Ra2025007TimezoneBleedTest {

    private static final String PATTERN = "yyyyMMddHHmm";
    private static final String MAKASSAR = "Asia/Makassar";
    private static final String JAKARTA = "Asia/Jakarta";
    private static final long INSTANT = 1749954600000L; // 2025-06-15 02:30 UTC = 10:30 WITA = 09:30 WIB

    @Test
    public void testEachThreadGetsItsOwnZoneHour() throws Exception {
        final CountDownLatch makassarInsideFormat = new CountDownLatch(1);
        final CountDownLatch jakartaDone = new CountDownLatch(1);
        final AtomicReference makassarResult = new AtomicReference();
        final AtomicReference jakartaResult = new AtomicReference();
        final AtomicReference error = new AtomicReference();

        final Date handOff = new Date(INSTANT) {
            private static final long serialVersionUID = 1L;
            private boolean first = true;

            public long getTime() {
                if (first && "ra2025007-makassar".equals(Thread.currentThread().getName())) {
                    first = false;
                    makassarInsideFormat.countDown();
                    try {
                        jakartaDone.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.getTime();
            }
        };

        Thread makassar = new Thread(new Runnable() {
            public void run() {
                try {
                    makassarResult.set(DateUtil.format(handOff, PATTERN, MAKASSAR));
                } catch (Throwable t) {
                    error.set(t);
                }
            }
        }, "ra2025007-makassar");
        Thread jakarta = new Thread(new Runnable() {
            public void run() {
                try {
                    makassarInsideFormat.await(5, TimeUnit.SECONDS);
                    jakartaResult.set(DateUtil.format(new Date(INSTANT), PATTERN, JAKARTA));
                } catch (Throwable t) {
                    error.set(t);
                } finally {
                    jakartaDone.countDown();
                }
            }
        }, "ra2025007-jakarta");

        makassar.start();
        jakarta.start();
        makassar.join(30000L);
        jakarta.join(30000L);
        if (error.get() != null) {
            throw new AssertionError("formatter thread failed: " + error.get());
        }

        assertEquals(expected(JAKARTA), jakartaResult.get(), "Jakarta thread");
        assertEquals(expected(MAKASSAR), makassarResult.get(), "RA-2025-007: Makassar time rendered with the zone another thread set on the shared cached "
                + "SimpleDateFormat (Jakarta = " + expected(JAKARTA) + ")");
    }

    private static String expected(String tz) {
        SimpleDateFormat f = new SimpleDateFormat(PATTERN);
        f.setTimeZone(TimeZone.getTimeZone(tz));
        return f.format(new Date(INSTANT));
    }
}

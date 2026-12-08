package com.meridiantel.bss.ums.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.scheduling.support.CronExpression;

import com.meridiantel.bss.ums.Main;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.StreamConfigLoader;
import com.meridiantel.bss.ums.engine.MediationEngine;

/** The Java config replaces ums-context.xml: same bean ids, same property sources and override order. */
public class UmsConfigTest {

    private ConfigurableApplicationContext ctx;

    @AfterEach
    public void tearDown() {
        if (ctx != null) ctx.close();
        System.clearProperty("ums.scheduler.autoStart");
        System.clearProperty("stream.SMSC_SG.timezone");
    }

    private ConfigurableApplicationContext start(boolean runOnce, String... args) {
        SpringApplication app = new SpringApplication(Main.class);
        Map<String, Object> defaults = Main.defaultPropertiesForTest(runOnce);
        defaults.put("spring.main.keep-alive", "false");
        app.setDefaultProperties(defaults);
        String[] all = Arrays.copyOf(args, args.length + 1);
        all[args.length] = "--ums.dataDir=target/ums-config-test-" + System.nanoTime();
        return ctx = app.run(all);
    }

    @Test
    public void testRunOnceContextHasEveryXmlBeanAndNoScheduler() {
        System.setProperty("ums.scheduler.autoStart", "false");
        start(true);
        List<String> ids = Arrays.asList("subscriberCache", "ratingZoneTable", "roamingPartnerTable", "collectorFactory",
                "decoderFactory", "validator", "normalizer", "duplicateChecker", "aggregator", "enricher", "filter",
                "fraudRule", "auditLogger", "streamProcessor", "streamConfigLoader", "mediationEngine");
        for (String id : ids) {
            assertTrue(ctx.containsBean(id), id);
        }
        assertTrue(ctx.getBean(MediationEngine.class) != null);
        assertTrue(ctx.getBeansOfType(MediationScheduler.class).isEmpty(), "run-once: no schedule");
    }

    @Test
    public void testDaemonContextHasScheduler() {
        start(false);
        assertEquals(1, ctx.getBeansOfType(MediationScheduler.class).size());
    }

    @Test
    public void testStreamsFromUmsPropertiesWithSystemPropertyOverride() {
        System.setProperty("ums.scheduler.autoStart", "false");
        System.setProperty("stream.SMSC_SG.timezone", "UTC");
        start(true);
        List streams = ctx.getBean(StreamConfigLoader.class).load();
        assertEquals(4, streams.size());
        StreamConfig msc = (StreamConfig) streams.get(0);
        assertEquals("MSC_SG", msc.getName());
        assertEquals("CDR_MSC.*\\.ber", msc.getFilePattern());
        StreamConfig id = (StreamConfig) streams.get(1);
        assertEquals("Asia/Jakarta", id.getTimezone());
        assertEquals("LOCAL", id.getCollector());
        assertEquals(22, id.getSftpPort());
        assertEquals("/export/cdr/out", id.getSftpRemoteDir());
        assertEquals(null, id.getSftpPassword(), "no password in ums.properties");
        assertEquals("UTC", ((StreamConfig) streams.get(3)).getTimezone(), "system property overrides ums.properties");
    }

    @Test
    public void testCommandLineOverride() {
        System.setProperty("ums.scheduler.autoStart", "false");
        start(true, "--ums.streams=PGW_SG");
        List streams = ctx.getBean(StreamConfigLoader.class).load();
        assertEquals(1, streams.size());
    }

    @Test
    public void testFtpCollectorFailsAtStartup() {
        System.setProperty("ums.scheduler.autoStart", "false");
        Exception e = assertThrows(Exception.class,
                () -> start(true, "--ums.streams=MSC_ID", "--stream.MSC_ID.collector=FTP"));
        Throwable root = e;
        while (root.getCause() != null) root = root.getCause();
        assertTrue(root instanceof IllegalArgumentException, String.valueOf(root));
        assertTrue(root.getMessage().contains("collector=FTP is no longer supported"), root.getMessage());
    }

    @Test
    public void testCronIsSpringSyntaxAndEveryQuarterHour() {
        System.setProperty("ums.scheduler.autoStart", "false");
        start(true);
        String cron = ctx.getEnvironment().getProperty("ums.schedule.cron");
        assertEquals("0 0/15 * * * *", cron);
        java.time.LocalDateTime t = java.time.LocalDateTime.of(2025, 6, 15, 10, 7, 30);
        assertEquals(java.time.LocalDateTime.of(2025, 6, 15, 10, 15), CronExpression.parse(cron).next(t));
        assertFalse(ctx.getBeansOfType(UmsProperties.class).isEmpty());
    }
}

package com.meridiantel.bss.ums;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.ConfigurableApplicationContext;

import com.meridiantel.bss.ums.engine.MediationEngine;
import com.meridiantel.bss.ums.tools.SampleCdrGenerator;

/**
 * UMS entry point.
 * <pre>
 *   java -jar ums.jar daemon            # start with the cron schedule (every 15 min)
 *   java -jar ums.jar run-once          # one cycle then exit (used by ops for re-runs)
 *   java -jar ums.jar gen-samples DIR   # write sample network files into DIR/input
 * </pre>
 * Configuration: classpath ums.properties &lt; file:conf/ums.properties &lt; environment variables
 * &lt; system properties.
 */
@SpringBootApplication
public class Main {

    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) throws Exception {
        final String mode = args.length > 0 ? args[0] : "daemon";
        if ("gen-samples".equals(mode)) {
            SampleCdrGenerator.main(Arrays.copyOfRange(args, 1, args.length));
            return;
        }
        boolean runOnce = "run-once".equals(mode);
        if (runOnce) {
            System.setProperty("ums.scheduler.autoStart", "false");
        }

        SpringApplication app = new SpringApplication(Main.class);
        app.setDefaultProperties(defaultProperties(runOnce));
        // logged once the Boot logging system is initialised, before any bean is created
        app.addListeners((ApplicationListener<ApplicationEnvironmentPreparedEvent>) e ->
                log.info("UMS Usage Mediation System 5.2 starting in " + mode + " mode"));
        ConfigurableApplicationContext ctx = app.run(args);

        if (runOnce) {
            ctx.getBean(MediationEngine.class).runAll();
            System.exit(SpringApplication.exit(ctx));
        }
        log.info("Daemon started, waiting for scheduled runs");
    }

    /** Visible for UmsConfigTest. */
    public static Map<String, Object> defaultPropertiesForTest(boolean runOnce) {
        return defaultProperties(runOnce);
    }

    private static Map<String, Object> defaultProperties(boolean runOnce) {
        Map<String, Object> p = new HashMap<>();
        p.put("spring.config.location", "classpath:/ums.properties,optional:file:./conf/ums.properties");
        p.put("spring.main.banner-mode", "off");
        p.put("spring.main.log-startup-info", "false");
        p.put("spring.main.web-application-type", "none");
        p.put("spring.main.keep-alive", String.valueOf(!runOnce));
        return p;
    }
}

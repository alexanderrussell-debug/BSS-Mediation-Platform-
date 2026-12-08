package com.meridiantel.bss.ums.config;

import org.springframework.scheduling.annotation.Scheduled;

import com.meridiantel.bss.ums.engine.MediationEngine;

/**
 * Runs a mediation cycle on {@code ums.schedule.cron}. Overlapping cycles are skipped by the
 * running guard in {@link MediationEngine#runAll()} (the old Quartz job had concurrent=false).
 */
public class MediationScheduler {

    private final MediationEngine engine;

    public MediationScheduler(MediationEngine engine) {
        this.engine = engine;
    }

    @Scheduled(cron = "${ums.schedule.cron}")
    public void run() {
        engine.runAll();
    }
}

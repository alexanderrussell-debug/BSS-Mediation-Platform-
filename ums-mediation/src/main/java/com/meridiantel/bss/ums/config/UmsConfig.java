package com.meridiantel.bss.ums.config;

import java.io.File;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.annotation.EnableScheduling;

import com.meridiantel.bss.ums.audit.AuditLogger;
import com.meridiantel.bss.ums.billingsvc.BillingSinkFactory;
import com.meridiantel.bss.ums.billingsvc.KafkaBillingSinkFactory;
import com.meridiantel.bss.ums.collect.CollectorFactory;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.StreamConfigLoader;
import com.meridiantel.bss.ums.decode.DecoderFactory;
import com.meridiantel.bss.ums.decodesvc.KafkaDecoderFactory;
import com.meridiantel.bss.ums.engine.MediationEngine;
import com.meridiantel.bss.ums.engine.StreamProcessor;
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

/** UMS wiring (formerly ums-context.xml). Bean names are the old XML ids. */
@Configuration
@EnableConfigurationProperties(UmsProperties.class)
public class UmsConfig {

    // ===================== reference data =====================

    @Bean(initMethod = "load")
    public SubscriberCache subscriberCache(UmsProperties p) {
        SubscriberCache c = new SubscriberCache();
        c.setFile(p.ref().subscribers());
        return c;
    }

    @Bean(initMethod = "load")
    public RatingZoneTable ratingZoneTable(UmsProperties p) {
        RatingZoneTable t = new RatingZoneTable();
        t.setFile(p.ref().ratingZones());
        return t;
    }

    @Bean(initMethod = "load")
    public RoamingPartnerTable roamingPartnerTable(UmsProperties p) {
        RoamingPartnerTable t = new RoamingPartnerTable();
        t.setFile(p.ref().roamingPartners());
        return t;
    }

    // ===================== processing chain =====================

    @Bean
    public CollectorFactory collectorFactory() {
        return new CollectorFactory();
    }

    /** ums.decode.mode=local (default): in-process decoders; kafka: decoder-svc (see README "decoder-svc"). */
    @Bean
    public DecoderFactory decoderFactory(UmsProperties p) {
        UmsProperties.Decode d = p.decode();
        if (d == null || d.mode() == UmsProperties.DecodeMode.LOCAL) {
            return new DecoderFactory();
        }
        return new KafkaDecoderFactory(d.kafka().bootstrapServers(), new File(d.inbox()), d.timeout());
    }

    @Bean
    public RecordValidator validator() {
        return new RecordValidator();
    }

    @Bean
    public RecordNormalizer normalizer() {
        return new RecordNormalizer();
    }

    @Bean(initMethod = "load", destroyMethod = "save")
    public DuplicateChecker duplicateChecker(UmsProperties p) {
        DuplicateChecker d = new DuplicateChecker();
        d.setStateFile(p.dataDir() + "/state/dedup.ser");
        return d;
    }

    @Bean(initMethod = "load", destroyMethod = "save")
    public PartialCdrAggregator aggregator(UmsProperties p) {
        PartialCdrAggregator a = new PartialCdrAggregator();
        a.setStateFile(p.dataDir() + "/state/pending.ser");
        return a;
    }

    @Bean
    public RecordEnricher enricher(SubscriberCache subscriberCache, RatingZoneTable ratingZoneTable,
            RoamingPartnerTable roamingPartnerTable, UmsProperties p) {
        RecordEnricher e = new RecordEnricher();
        e.setSubscriberCache(subscriberCache);
        e.setRatingZoneTable(ratingZoneTable);
        e.setRoamingPartnerTable(roamingPartnerTable);
        e.setPeakStartHour(p.tariff().peakStart());
        e.setPeakEndHour(p.tariff().peakEnd());
        return e;
    }

    @Bean
    public RecordFilter filter(UmsProperties p) {
        RecordFilter f = new RecordFilter();
        f.setTestMsisdns(p.filter().testMsisdns());
        return f;
    }

    @Bean
    public FraudRule fraudRule() {
        return new FraudRule();
    }

    @Bean
    public AuditLogger auditLogger(UmsProperties p) {
        AuditLogger a = new AuditLogger();
        a.setAuditDir(p.dataDir() + "/audit");
        return a;
    }

    /** ums.billing.mode=local (default): in-process BillingUdrWriter; kafka: billcore-udr-adapter. */
    @Bean
    public BillingSinkFactory billingSinkFactory(UmsProperties p) {
        UmsProperties.Billing b = p.billing();
        if (b == null || b.mode() == UmsProperties.BillingMode.LOCAL) {
            return new BillingSinkFactory();
        }
        return new KafkaBillingSinkFactory(b.kafka().bootstrapServers(), b.timeout());
    }

    @Bean
    public StreamProcessor streamProcessor(UmsProperties p, CollectorFactory collectorFactory,
            DecoderFactory decoderFactory, RecordValidator validator, RecordNormalizer normalizer,
            DuplicateChecker duplicateChecker, PartialCdrAggregator aggregator, RecordEnricher enricher,
            RecordFilter filter, FraudRule fraudRule, AuditLogger auditLogger,
            BillingSinkFactory billingSinkFactory) {
        StreamProcessor s = new StreamProcessor();
        s.setDataDir(p.dataDir());
        s.setArchiveEnabled(p.archive().enabled());
        s.setCollectorFactory(collectorFactory);
        s.setDecoderFactory(decoderFactory);
        s.setValidator(validator);
        s.setNormalizer(normalizer);
        s.setDuplicateChecker(duplicateChecker);
        s.setAggregator(aggregator);
        s.setEnricher(enricher);
        s.setFilter(filter);
        s.setFraudRule(fraudRule);
        s.setAuditLogger(auditLogger);
        s.setBillingSinkFactory(billingSinkFactory);
        return s;
    }

    @Bean
    public StreamConfigLoader streamConfigLoader(Environment environment, UmsProperties p) {
        StreamConfigLoader l = new StreamConfigLoader();
        l.setPropertyResolver(environment);
        l.setDataDir(p.dataDir());
        return l;
    }

    @Bean
    public MediationEngine mediationEngine(StreamConfigLoader streamConfigLoader, StreamProcessor streamProcessor,
            CollectorFactory collectorFactory) {
        // fail at startup, not in the first cycle, on an unsupported collector (e.g. collector=FTP)
        for (Object o : streamConfigLoader.load()) {
            collectorFactory.getCollector(((StreamConfig) o).getCollector());
        }
        MediationEngine m = new MediationEngine();
        m.setStreamConfigLoader(streamConfigLoader);
        m.setStreamProcessor(streamProcessor);
        return m;
    }

    // ===================== schedule (off in run-once mode) =====================

    @Configuration
    @EnableScheduling
    @ConditionalOnProperty(name = "ums.scheduler.autoStart", havingValue = "true", matchIfMissing = true)
    static class SchedulingConfig {

        @Bean
        public MediationScheduler mediationScheduler(MediationEngine mediationEngine) {
            return new MediationScheduler(mediationEngine);
        }
    }
}

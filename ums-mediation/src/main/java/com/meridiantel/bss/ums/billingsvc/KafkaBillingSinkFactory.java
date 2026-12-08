package com.meridiantel.bss.ums.billingsvc;

import java.time.Duration;

import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.output.BillingSink;

/** {@link BillingSinkFactory} delegating to {@code billcore-udr-adapter} over Kafka. */
public class KafkaBillingSinkFactory extends BillingSinkFactory {

    private final String bootstrapServers;
    private final Duration timeout;

    public KafkaBillingSinkFactory(String bootstrapServers, Duration timeout) {
        this.bootstrapServers = bootstrapServers;
        this.timeout = timeout;
    }

    @Override
    public BillingSink open(String dataDir, StreamConfig cfg, String sourceFile, long seq, String ts) {
        return new KafkaBillingSink(bootstrapServers, timeout, cfg, sourceFile);
    }
}

package com.meridiantel.bss.ums.decodesvc;

import java.io.File;
import java.time.Duration;

import com.meridiantel.bss.ums.decode.Decoder;
import com.meridiantel.bss.ums.decode.DecoderFactory;

/**
 * ums.decode.mode=kafka: every stream type is decoded by decoder-svc. Unknown stream types still
 * fail here, before the file is handed off, exactly like the in-process factory.
 */
public class KafkaDecoderFactory extends DecoderFactory {

    private final KafkaDecoder decoder;

    public KafkaDecoderFactory(String bootstrapServers, File inbox, Duration timeout) {
        this.decoder = new KafkaDecoder(bootstrapServers, inbox, timeout);
    }

    @Override
    public Decoder getDecoder(String streamType) {
        super.getDecoder(streamType);
        return decoder;
    }
}

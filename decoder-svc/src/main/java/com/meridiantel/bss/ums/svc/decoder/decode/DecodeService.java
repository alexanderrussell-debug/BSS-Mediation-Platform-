package com.meridiantel.bss.ums.svc.decoder.decode;

import java.util.Collections;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.meridiantel.bss.ums.contract.DecoderHandoff;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.decode.Decoder;
import com.meridiantel.bss.ums.decode.DecoderFactory;

/** Runs the ums-core decoder for the hand-off's stream type. */
@Service
public class DecodeService {

    private static final Logger log = LoggerFactory.getLogger(DecodeService.class);

    private final DecoderFactory decoderFactory = new DecoderFactory();

    public DecodedFile decode(DecoderHandoff h) {
        String stream = h.stream().getName();
        String name = h.file().getName();
        try {
            Decoder decoder = decoderFactory.getDecoder(h.stream().getType());
            @SuppressWarnings("unchecked")
            List<UsageRecord> records = decoder.decode(h.file(), h.stream());
            long rejected = records.stream().filter(DecodedFile::isRejected).count();
            log.info("{}: decoded {} ({} records, {} rejected R00) handoff {}", stream, name, records.size(), rejected,
                    h.handoffId());
            return new DecodedFile(h.handoffId(), stream, name, records, null);
        } catch (Exception e) {
            // same text the monolith puts in the control totals status ("ERROR: " + message)
            log.error("{}: cannot decode {} handoff {}", stream, name, h.handoffId(), e);
            return new DecodedFile(h.handoffId(), stream, name, Collections.emptyList(), String.valueOf(e.getMessage()));
        }
    }
}

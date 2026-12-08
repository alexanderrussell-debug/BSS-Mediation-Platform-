package com.meridiantel.bss.ums.svc.decoder.inbox;

import java.io.File;
import java.io.IOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.meridiantel.bss.ums.contract.DecoderHandoff;
import com.meridiantel.bss.ums.svc.decoder.DecoderProperties;
import com.meridiantel.bss.ums.svc.decoder.decode.DecodeService;
import com.meridiantel.bss.ums.svc.decoder.decode.DecodedFile;
import com.meridiantel.bss.ums.svc.decoder.decode.DecodedFilePublisher;

/**
 * Scans the inbox, decodes each complete hand-off and deletes it once published. A hand-off whose
 * publish fails (Kafka down) stays in the inbox and is retried on the next scan; the transaction
 * makes the retry produce each record once.
 */
@Component
public class InboxPoller {

    private static final Logger log = LoggerFactory.getLogger(InboxPoller.class);

    private final File inbox;
    private final DecodeService decodeService;
    private final DecodedFilePublisher publisher;

    public InboxPoller(DecoderProperties props, DecodeService decodeService, DecodedFilePublisher publisher) {
        this.inbox = new File(props.inbox());
        this.decodeService = decodeService;
        this.publisher = publisher;
        if (!inbox.isDirectory() && !inbox.mkdirs()) {
            throw new IllegalStateException("decoder.inbox " + inbox + " does not exist and cannot be created");
        }
        log.info("decoder-svc inbox {}", inbox.getAbsolutePath());
    }

    @Scheduled(fixedDelayString = "${decoder.poll-interval-ms:500}")
    public void poll() {
        for (File dir : DecoderHandoff.pending(inbox)) {
            DecoderHandoff h;
            try {
                h = DecoderHandoff.read(dir);
            } catch (IOException | RuntimeException e) {
                log.error("invalid hand-off {} - moved aside", dir, e);
                dir.renameTo(new File(inbox, ".invalid-" + dir.getName()));
                continue;
            }
            DecodedFile decoded = decodeService.decode(h);
            try {
                publisher.publish(decoded);
            } catch (RuntimeException e) {
                log.error("{}: publish of {} failed, retrying next scan", h.stream().getName(), h.file().getName(), e);
                return;
            }
            DecoderHandoff.delete(dir);
        }
    }
}

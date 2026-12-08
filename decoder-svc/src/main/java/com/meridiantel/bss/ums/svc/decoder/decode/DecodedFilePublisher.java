package com.meridiantel.bss.ums.svc.decoder.decode;

/** Publishes a decoded file atomically: all of its records and its end-of-file event, or nothing. */
public interface DecodedFilePublisher {

    void publish(DecodedFile file);
}

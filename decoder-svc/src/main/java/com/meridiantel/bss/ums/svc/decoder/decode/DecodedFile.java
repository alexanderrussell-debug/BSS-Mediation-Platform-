package com.meridiantel.bss.ums.svc.decoder.decode;

import java.util.List;

import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * The decoder output of one hand-off, in decoder order. Records with extra DECODE_ERROR are
 * rejects (R00). {@code failure} is set (and {@code records} empty) when the file could not be
 * decoded at all.
 */
public record DecodedFile(String handoffId, String sourceStream, String sourceFile,
        List<UsageRecord> records, String failure) {

    public static final String DECODE_ERROR = "DECODE_ERROR";

    public static boolean isRejected(UsageRecord u) {
        return u.getExtra().get(DECODE_ERROR) != null;
    }

    /** Reject text, identical to the R00 text the monolith writes to the reject file. */
    public static String rejectReason(UsageRecord u) {
        return "Decode error: " + u.getExtra().get(DECODE_ERROR);
    }
}

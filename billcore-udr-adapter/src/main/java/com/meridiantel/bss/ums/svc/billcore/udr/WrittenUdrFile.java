package com.meridiantel.bss.ums.svc.billcore.udr;

/** Result of writing one BillCore UDR v2 file. */
public record WrittenUdrFile(
        String handoffId,
        String sourceStream,
        String sourceFile,
        long fileSeq,
        String outputFile,
        int recordCount,
        Outcome outcome,
        String error) {

    public enum Outcome { WRITTEN, EMPTY, FAILED }

    public static WrittenUdrFile written(String handoffId, String stream, String sourceFile,
            long seq, String outputFile, int count) {
        return new WrittenUdrFile(handoffId, stream, sourceFile, seq, outputFile, count, Outcome.WRITTEN, null);
    }

    public static WrittenUdrFile empty(String handoffId, String stream, String sourceFile, long seq) {
        return new WrittenUdrFile(handoffId, stream, sourceFile, seq, null, 0, Outcome.EMPTY, null);
    }

    public static WrittenUdrFile failed(String handoffId, String stream, String sourceFile, long seq, String error) {
        return new WrittenUdrFile(handoffId, stream, sourceFile, seq, null, 0, Outcome.FAILED, error);
    }
}

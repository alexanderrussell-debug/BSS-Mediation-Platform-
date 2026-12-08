package com.meridiantel.bss.ums.svc.decoder.kafka;

import java.nio.charset.StandardCharsets;
import java.util.List;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.meridiantel.bss.ums.avro.DecodeStatus;
import com.meridiantel.bss.ums.avro.DecodedFileEvent;
import com.meridiantel.bss.ums.avro.UsageRawEvent;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.UmsConstants;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.svc.decoder.decode.DecodedFile;
import com.meridiantel.bss.ums.svc.decoder.decode.DecodedFilePublisher;

/**
 * One Kafka transaction per file: every record to usage.raw or usage.rejected (R00), then the
 * usage.files event. Consumers read with isolation.level=read_committed, so they see a file
 * completely or not at all. All messages of a file share the key {@code <stream>/<file>} and so a
 * partition; recordIndex restores decoder order across the two record topics.
 */
@Component
public class KafkaDecodedFilePublisher implements DecodedFilePublisher {

    private final KafkaTemplate<String, byte[]> template;

    public KafkaDecodedFilePublisher(KafkaTemplate<String, byte[]> template) {
        this.template = template;
    }

    @Override
    public void publish(DecodedFile f) {
        String key = UmsTopics.key(f.sourceStream(), f.sourceFile());
        List<UsageRecord> records = f.records();
        int n = records.size();
        template.executeInTransaction(ops -> {
            int raw = 0;
            int rejected = 0;
            for (int i = 0; i < n; i++) {
                UsageRecord u = records.get(i);
                if (DecodedFile.isRejected(u)) {
                    UsageRejectedEvent e = UsageRejectedEvent.newBuilder()
                            .setHandoffId(f.handoffId()).setRecordIndex(i).setFileRecordCount(n)
                            .setReasonCode(UmsConstants.R_DECODE).setReason(DecodedFile.rejectReason(u))
                            .setRecord(UsageRecordMapper.toAvro(u)).build();
                    ops.send(record(UmsWireCodec.USAGE_REJECTED, key, UmsWireCodec.USAGE_REJECTED.encode(e)));
                    rejected++;
                } else {
                    UsageRawEvent e = UsageRawEvent.newBuilder()
                            .setHandoffId(f.handoffId()).setRecordIndex(i).setFileRecordCount(n)
                            .setRecord(UsageRecordMapper.toAvro(u)).build();
                    ops.send(record(UmsWireCodec.USAGE_RAW, key, UmsWireCodec.USAGE_RAW.encode(e)));
                    raw++;
                }
            }
            DecodedFileEvent done = DecodedFileEvent.newBuilder()
                    .setHandoffId(f.handoffId()).setSourceStream(f.sourceStream()).setSourceFile(f.sourceFile())
                    .setStatus(f.failure() == null ? DecodeStatus.DECODED : DecodeStatus.FAILED)
                    .setError(f.failure()).setRecordCount(raw).setRejectedCount(rejected).build();
            ops.send(record(UmsWireCodec.USAGE_FILES, key, UmsWireCodec.USAGE_FILES.encode(done)));
            return null;
        });
    }

    private static ProducerRecord<String, byte[]> record(UmsWireCodec<?> codec, String key, byte[] value) {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(codec.topic(), key, value);
        r.headers().add(UmsTopics.HEADER_SCHEMA, codec.schemaHeader().getBytes(StandardCharsets.US_ASCII));
        return r;
    }
}

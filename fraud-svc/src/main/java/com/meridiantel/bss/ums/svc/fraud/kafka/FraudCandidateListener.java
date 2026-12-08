package com.meridiantel.bss.ums.svc.fraud.kafka;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.meridiantel.bss.ums.avro.FraudCandidateEvent;
import com.meridiantel.bss.ums.avro.FraudFileEvent;
import com.meridiantel.bss.ums.avro.FraudVerdictEvent;
import com.meridiantel.bss.ums.avro.ScreeningStatus;
import com.meridiantel.bss.ums.contract.FraudCandidateMapper;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.svc.fraud.screen.FraudScreening;

/**
 * Consume-screen-produce, exactly once: the container runs each polled batch in a Kafka
 * transaction (KafkaTransactionManager), so everything published here and the consumer offsets of
 * the batch commit together. Candidates are read with isolation.level=read_committed. A verdict
 * keeps the candidate's key, screeningId, recordIndex and fileRecordCount, so UMS restores its order.
 * <p>
 * End of a file on usage.fraud.files, in the same transaction: SCREENED after the verdict on the
 * last candidate (recordIndex = fileRecordCount - 1; a file's candidates are one transaction on one
 * partition, so it comes last). A candidate that cannot be decoded fails its screening instead
 * (screeningId from the {@code ums-screening-id} header): FAILED is published, UMS moves the file to
 * error/ at once, and the screening's remaining candidates are skipped. Without that header the
 * value cannot be attributed to a file: it is logged and skipped, and UMS times out the file.
 */
@Component
public class FraudCandidateListener {

    private static final Logger log = LoggerFactory.getLogger(FraudCandidateListener.class);
    private static final int FAILED_SCREENINGS_KEPT = 10_000;

    private final FraudScreening screening;
    private final KafkaTemplate<String, byte[]> template;
    /** recently failed screenings, whose remaining candidates are skipped */
    private final Set<String> failed = Collections.newSetFromMap(Collections.synchronizedMap(
            new LinkedHashMap<String, Boolean>() {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > FAILED_SCREENINGS_KEPT;
                }
            }));

    public FraudCandidateListener(FraudScreening screening, KafkaTemplate<String, byte[]> template) {
        this.screening = screening;
        this.template = template;
    }

    @KafkaListener(topics = UmsTopics.USAGE_FRAUD_CANDIDATES, batch = "true")
    public void onCandidates(List<ConsumerRecord<String, byte[]>> records) {
        for (ConsumerRecord<String, byte[]> r : records) {
            String headerId = header(r, UmsTopics.HEADER_SCREENING_ID);
            if (headerId != null && failed.contains(headerId)) {
                continue;
            }
            FraudCandidateEvent c;
            UsageRecord u;
            try {
                c = UmsWireCodec.USAGE_FRAUD_CANDIDATES.decode(r.value());
                u = FraudCandidateMapper.fromAvro(c);
            } catch (RuntimeException e) {
                fail(r, headerId, e);
                continue;
            }
            if (failed.contains(c.getScreeningId())) {
                continue;
            }
            FraudScreening.Verdict v = screening.screen(u);
            String stream = c.getRecord().getSourceStream();
            String file = c.getRecord().getSourceFile();
            send(UmsTopics.USAGE_FRAUD, stream, file, UmsWireCodec.USAGE_FRAUD.schemaHeader(),
                    UmsWireCodec.USAGE_FRAUD.encode(FraudVerdictEvent.newBuilder()
                            .setScreeningId(c.getScreeningId()).setRecordIndex(c.getRecordIndex())
                            .setFileRecordCount(c.getFileRecordCount()).setSourceStream(stream).setSourceFile(file)
                            .setSuspicious(v.suspicious()).setFmsRecord(v.fmsRecord()).build()));
            if (c.getRecordIndex() == c.getFileRecordCount() - 1) {
                sendFileEvent(fileEvent(c.getScreeningId(), stream, file, ScreeningStatus.SCREENED, null,
                        c.getFileRecordCount()));
            }
        }
    }

    private void fail(ConsumerRecord<String, byte[]> r, String screeningId, RuntimeException e) {
        String where = r.topic() + "-" + r.partition() + "@" + r.offset();
        int slash = r.key() == null ? -1 : r.key().indexOf('/');
        if (screeningId == null || slash < 0) {
            log.error("{} {}: cannot be decoded and has no screening to fail, skipped: {}", r.key(), where, e.getMessage());
            return;
        }
        String error = "candidate " + where + " cannot be decoded: " + e.getMessage();
        log.error("{} screening {} FAILED: {}", r.key(), screeningId, error);
        failed.add(screeningId);
        sendFileEvent(fileEvent(screeningId, r.key().substring(0, slash), r.key().substring(slash + 1),
                ScreeningStatus.FAILED, error, 0));
    }

    private static FraudFileEvent fileEvent(String screeningId, String stream, String file, ScreeningStatus status,
            String error, int fileRecordCount) {
        return FraudFileEvent.newBuilder().setScreeningId(screeningId).setSourceStream(stream).setSourceFile(file)
                .setStatus(status).setError(error).setFileRecordCount(fileRecordCount).build();
    }

    private void sendFileEvent(FraudFileEvent e) {
        send(UmsTopics.USAGE_FRAUD_FILES, e.getSourceStream(), e.getSourceFile(),
                UmsWireCodec.USAGE_FRAUD_FILES.schemaHeader(), UmsWireCodec.USAGE_FRAUD_FILES.encode(e));
    }

    private void send(String topic, String stream, String file, String schemaHeader, byte[] value) {
        ProducerRecord<String, byte[]> pr = new ProducerRecord<>(topic, UmsTopics.key(stream, file), value);
        pr.headers().add(UmsTopics.HEADER_SCHEMA, schemaHeader.getBytes(StandardCharsets.US_ASCII));
        template.send(pr);
    }

    private static String header(ConsumerRecord<String, byte[]> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}

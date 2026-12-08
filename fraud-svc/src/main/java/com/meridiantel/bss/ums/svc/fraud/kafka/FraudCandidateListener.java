package com.meridiantel.bss.ums.svc.fraud.kafka;

import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.meridiantel.bss.ums.avro.FraudCandidateEvent;
import com.meridiantel.bss.ums.avro.FraudVerdictEvent;
import com.meridiantel.bss.ums.contract.FraudCandidateMapper;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.svc.fraud.screen.FraudScreening;

/**
 * Consume-screen-produce, exactly once: the container runs each polled batch in a Kafka
 * transaction (KafkaTransactionManager), so the verdicts and the consumer offsets of the batch
 * commit together. Candidates are read with isolation.level=read_committed. A verdict keeps the
 * candidate's key, screeningId, recordIndex and fileRecordCount, so UMS restores its order. A value
 * that cannot be decoded (unknown schema) is logged and skipped - it has no screening to answer,
 * and retrying it would block the partition; UMS times out that file.
 */
@Component
public class FraudCandidateListener {

    private static final Logger log = LoggerFactory.getLogger(FraudCandidateListener.class);

    private final FraudScreening screening;
    private final KafkaTemplate<String, byte[]> template;

    public FraudCandidateListener(FraudScreening screening, KafkaTemplate<String, byte[]> template) {
        this.screening = screening;
        this.template = template;
    }

    @KafkaListener(topics = UmsTopics.USAGE_FRAUD_CANDIDATES, batch = "true")
    public void onCandidates(List<ConsumerRecord<String, byte[]>> records) {
        for (ConsumerRecord<String, byte[]> r : records) {
            FraudCandidateEvent c;
            try {
                c = UmsWireCodec.USAGE_FRAUD_CANDIDATES.decode(r.value());
            } catch (UncheckedIOException e) {
                log.error("{} {}-{}@{}: skipped: {}", r.key(), r.topic(), r.partition(), r.offset(), e.getMessage());
                continue;
            }
            FraudScreening.Verdict v = screening.screen(FraudCandidateMapper.fromAvro(c));
            FraudVerdictEvent out = FraudVerdictEvent.newBuilder()
                    .setScreeningId(c.getScreeningId()).setRecordIndex(c.getRecordIndex())
                    .setFileRecordCount(c.getFileRecordCount())
                    .setSourceStream(c.getRecord().getSourceStream()).setSourceFile(c.getRecord().getSourceFile())
                    .setSuspicious(v.suspicious()).setFmsRecord(v.fmsRecord()).build();
            String key = UmsTopics.key(out.getSourceStream(), out.getSourceFile());
            ProducerRecord<String, byte[]> pr = new ProducerRecord<>(UmsTopics.USAGE_FRAUD, key, UmsWireCodec.USAGE_FRAUD.encode(out));
            pr.headers().add(UmsTopics.HEADER_SCHEMA, UmsWireCodec.USAGE_FRAUD.schemaHeader().getBytes(StandardCharsets.US_ASCII));
            template.send(pr);
        }
    }
}

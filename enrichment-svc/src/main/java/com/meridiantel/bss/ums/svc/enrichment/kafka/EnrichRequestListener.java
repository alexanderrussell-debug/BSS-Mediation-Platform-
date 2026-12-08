package com.meridiantel.bss.ums.svc.enrichment.kafka;

import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.meridiantel.bss.ums.avro.EnrichRequestEvent;
import com.meridiantel.bss.ums.avro.EnrichStatus;
import com.meridiantel.bss.ums.avro.EnrichedBatchEvent;
import com.meridiantel.bss.ums.avro.EnrichedRecordEvent;
import com.meridiantel.bss.ums.avro.UsageRecordData;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;
import com.meridiantel.bss.ums.contract.EnrichmentMapper;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.svc.enrichment.enrich.EnrichBatch;
import com.meridiantel.bss.ums.svc.enrichment.enrich.EnrichService;
import com.meridiantel.bss.ums.svc.enrichment.enrich.EnrichedBatch;

/**
 * Read-process-write, one Kafka transaction per usage.enrich batch: every record to usage.enriched
 * or usage.rejected (R10 / R20, original code and text), then the usage.enriched.batches event, and
 * the consumed usage.enrich offset. Consumers read with isolation.level=read_committed, so a batch is
 * seen completely or not at all, and a batch is answered exactly once even if the service restarts.
 * Replies keep the request key {@code <stream>/<file>}; recordIndex is the position in the request.
 */
@Component
public class EnrichRequestListener {

    private static final Logger log = LoggerFactory.getLogger(EnrichRequestListener.class);

    private final EnrichService service;
    private final KafkaTemplate<String, byte[]> template;

    public EnrichRequestListener(EnrichService service, KafkaTemplate<String, byte[]> template) {
        this.service = service;
        this.template = template;
    }

    @KafkaListener(id = "enrichment-svc", topics = UmsTopics.USAGE_ENRICH)
    public void onRequest(ConsumerRecord<String, byte[]> in) {
        EnrichRequestEvent req;
        try {
            req = UmsWireCodec.USAGE_ENRICH.decode(in.value());
        } catch (UncheckedIOException e) {
            // nothing to answer to: the requester times out and fails the file
            log.error("Skipping unreadable usage.enrich message " + in.topic() + "-" + in.partition() + "@"
                    + in.offset() + " key " + in.key() + ": " + e.getMessage());
            return;
        }
        List<UsageRecordData> data = req.getRecords();
        List<UsageRecord> records = new ArrayList<>(data.size());
        for (UsageRecordData d : data) {
            records.add(UsageRecordMapper.fromAvro(d));
        }
        EnrichedBatch out = service.enrich(new EnrichBatch(req.getBatchId(), req.getSourceStream(),
                req.getSourceFile(), req.getTimezone(), records));

        String key = UmsTopics.key(req.getSourceStream(), req.getSourceFile());
        int n = data.size();
        int enriched = 0;
        int rejected = 0;
        for (int i = 0; i < out.outcomes().size(); i++) {
            EnrichedBatch.Outcome o = out.outcomes().get(i);
            if (o.rejected()) {
                UsageRejectedEvent e = UsageRejectedEvent.newBuilder()
                        .setHandoffId(req.getBatchId()).setRecordIndex(i).setFileRecordCount(n)
                        .setReasonCode(o.rejectCode()).setReason(o.rejectReason())
                        .setRecord(data.get(i)).build();
                template.send(record(UmsWireCodec.USAGE_REJECTED, key, UmsWireCodec.USAGE_REJECTED.encode(e)));
                rejected++;
            } else {
                EnrichedRecordEvent e = EnrichedRecordEvent.newBuilder()
                        .setBatchId(req.getBatchId()).setRecordIndex(i).setBatchRecordCount(n)
                        .setRecord(data.get(i)).setEnrichment(EnrichmentMapper.toAvro(o.record())).build();
                template.send(record(UmsWireCodec.USAGE_ENRICHED, key, UmsWireCodec.USAGE_ENRICHED.encode(e)));
                enriched++;
            }
        }
        EnrichedBatchEvent done = EnrichedBatchEvent.newBuilder()
                .setBatchId(req.getBatchId()).setSourceStream(req.getSourceStream()).setSourceFile(req.getSourceFile())
                .setStatus(out.failure() == null ? EnrichStatus.ENRICHED : EnrichStatus.FAILED)
                .setError(out.failure()).setRecordCount(enriched).setRejectedCount(rejected).build();
        template.send(record(UmsWireCodec.USAGE_ENRICHED_BATCHES, key, UmsWireCodec.USAGE_ENRICHED_BATCHES.encode(done)));
        log.debug("Batch " + req.getBatchId() + " " + key + ": " + enriched + " enriched, " + rejected + " rejected");
    }

    private static ProducerRecord<String, byte[]> record(UmsWireCodec<?> codec, String key, byte[] value) {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(codec.topic(), key, value);
        r.headers().add(UmsTopics.HEADER_SCHEMA, codec.schemaHeader().getBytes(StandardCharsets.US_ASCII));
        return r;
    }
}

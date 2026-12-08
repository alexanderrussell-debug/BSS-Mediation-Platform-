package com.meridiantel.bss.ums.svc.enrichment.enrich;

import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.meridiantel.bss.ums.core.RejectException;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.RecordEnricher;

/** Runs the ums-core {@link RecordEnricher} over a batch, exactly as StreamProcessor calls it. */
@Service
public class EnrichService {

    private static final Logger log = LoggerFactory.getLogger(EnrichService.class);

    private final RecordEnricher enricher;

    public EnrichService(RecordEnricher enricher) {
        this.enricher = enricher;
    }

    public EnrichedBatch enrich(EnrichBatch batch) {
        StreamConfig cfg = new StreamConfig();
        cfg.setName(batch.sourceStream());
        cfg.setTimezone(batch.timezone());
        List<EnrichedBatch.Outcome> outcomes = new ArrayList<>(batch.records().size());
        for (int i = 0; i < batch.records().size(); i++) {
            UsageRecord u = batch.records().get(i);
            try {
                enricher.enrich(u, cfg);
                outcomes.add(new EnrichedBatch.Outcome(u, null, null));
            } catch (RejectException e) {
                outcomes.add(new EnrichedBatch.Outcome(u, e.getReasonCode(), e.getMessage()));
            } catch (RuntimeException e) {
                log.error("Batch " + batch.batchId() + " (" + batch.sourceStream() + "/" + batch.sourceFile()
                        + ") failed at record " + i, e);
                return new EnrichedBatch(batch, List.of(), String.valueOf(e.getMessage()));
            }
        }
        return new EnrichedBatch(batch, outcomes, null);
    }
}

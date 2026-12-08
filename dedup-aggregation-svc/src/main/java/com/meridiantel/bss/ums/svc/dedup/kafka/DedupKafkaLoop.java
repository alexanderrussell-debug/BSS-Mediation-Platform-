package com.meridiantel.bss.ums.svc.dedup.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.meridiantel.bss.ums.avro.DedupFileEvent;
import com.meridiantel.bss.ums.avro.DedupMarkEvent;
import com.meridiantel.bss.ums.avro.DedupOutcome;
import com.meridiantel.bss.ums.avro.DedupResultEvent;
import com.meridiantel.bss.ums.avro.DedupStatus;
import com.meridiantel.bss.ums.avro.NormalizedRecordEvent;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.process.DedupAggregationStage.Outcome;
import com.meridiantel.bss.ums.process.DedupAggregationStage.Result;
import com.meridiantel.bss.ums.svc.dedup.DedupProperties;
import com.meridiantel.bss.ums.svc.dedup.stage.FileCoordinator;
import com.meridiantel.bss.ums.svc.dedup.stage.FileCoordinator.Progress;
import com.meridiantel.bss.ums.svc.dedup.stage.FileCoordinator.Step;

/**
 * The service's only Kafka consumer: one thread reads usage.normalized and usage.dedup.marks
 * (read_committed) and feeds the {@link FileCoordinator}. Every step that produces events is one
 * Kafka transaction: the usage.dedup.files event, then its usage.deduped results, plus the
 * consumed offsets ({@link OffsetTracker}). State files are written before the transaction
 * commits; replays are answered from the journal. Runs as a single instance (the state is global).
 */
@Component
public class DedupKafkaLoop implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(DedupKafkaLoop.class);

    private final ConsumerFactory<String, byte[]> consumerFactory;
    private final KafkaTemplate<String, byte[]> template;
    private final FileCoordinator coordinator;
    private final Duration pollTimeout;
    private final OffsetTracker offsets = new OffsetTracker();
    private volatile boolean running;
    private volatile Consumer<String, byte[]> consumer;
    private Thread thread;

    public DedupKafkaLoop(ConsumerFactory<String, byte[]> consumerFactory, KafkaTemplate<String, byte[]> template,
            FileCoordinator coordinator, DedupProperties p) {
        this.consumerFactory = consumerFactory;
        this.template = template;
        this.coordinator = coordinator;
        this.pollTimeout = p.pollTimeout();
    }

    @Override
    public synchronized void start() {
        running = true;
        thread = new Thread(this::loop, "dedup-kafka");
        thread.start();
    }

    @Override
    public synchronized void stop() {
        running = false;
        Consumer<String, byte[]> c = consumer;
        if (c != null) {
            c.wakeup();
        }
        try {
            thread.join(10000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void loop() {
        while (running) {
            try (Consumer<String, byte[]> c = consumerFactory.createConsumer()) {
                consumer = c;
                c.subscribe(List.of(UmsTopics.USAGE_NORMALIZED, UmsTopics.USAGE_DEDUP_MARKS), new ConsumerRebalanceListener() {
                    public void onPartitionsRevoked(Collection<TopicPartition> parts) {
                        offsets.clear();
                    }

                    public void onPartitionsAssigned(Collection<TopicPartition> parts) {
                        log.info("Assigned " + parts);
                    }
                });
                while (running) {
                    ConsumerRecords<String, byte[]> records = c.poll(pollTimeout);
                    for (ConsumerRecord<String, byte[]> r : records) {
                        handle(c, dispatch(r));
                    }
                    handle(c, coordinator.tick(System.currentTimeMillis()));
                }
            } catch (WakeupException e) {
                if (running) {
                    log.warn("Unexpected wakeup, restarting the consumer");
                }
            } catch (RuntimeException e) {
                // e.g. a failed transaction: start over from the committed offsets
                log.error("Dedup loop failed, restarting from the committed offsets", e);
                coordinator.reset();
                offsets.clear();
                pause();
            }
        }
    }

    private static void pause() {
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private Step dispatch(ConsumerRecord<String, byte[]> r) {
        TopicPartition tp = new TopicPartition(r.topic(), r.partition());
        offsets.consumed(tp, r.offset());
        long now = System.currentTimeMillis();
        try {
            if (UmsTopics.USAGE_NORMALIZED.equals(r.topic())) {
                NormalizedRecordEvent e = UmsWireCodec.USAGE_NORMALIZED.decode(r.value());
                offsets.hold(e.getFileId(), tp, r.offset());
                return coordinator.onRecord(e.getFileId(), e.getRecordIndex(), e.getRecordCount(),
                        UsageRecordMapper.fromAvro(e.getRecord()), now);
            }
            DedupMarkEvent m = UmsWireCodec.USAGE_DEDUP_MARKS.decode(r.value());
            return coordinator.onMarks(m.getFileId(), m.getSegment(), m.getRecordIndexes(), now);
        } catch (RuntimeException ex) {
            log.error("Skipping unreadable message " + r.topic() + "-" + r.partition() + "@" + r.offset() + ": " + ex);
            return new Step(List.of(), Set.of());
        }
    }

    private void handle(Consumer<String, byte[]> c, Step step) {
        offsets.release(step.finished());
        if (step.out().isEmpty() && step.finished().isEmpty()) {
            return;
        }
        Map<TopicPartition, OffsetAndMetadata> commit = offsets.committable();
        template.executeInTransaction(ops -> {
            for (Progress p : step.out()) {
                String key = UmsTopics.key(p.sourceStream(), p.sourceFile());
                DedupFileEvent fe = DedupFileEvent.newBuilder().setFileId(p.fileId()).setSourceStream(p.sourceStream())
                        .setSourceFile(p.sourceFile()).setSegment(p.segment()).setStatus(DedupStatus.valueOf(p.status().name()))
                        .setResultCount(p.results().size()).setMarked(p.marked()).setError(p.error()).build();
                ops.send(record(UmsWireCodec.USAGE_DEDUP_FILES, key, UmsWireCodec.USAGE_DEDUP_FILES.encode(fe)));
                for (Result res : p.results()) {
                    DedupResultEvent re = DedupResultEvent.newBuilder().setFileId(p.fileId()).setSegment(p.segment())
                            .setRecordIndex(res.recordIndex()).setOutcome(DedupOutcome.valueOf(res.outcome().name()))
                            .setRecord(res.outcome() == Outcome.PASS ? UsageRecordMapper.toAvro(res.record()) : null).build();
                    ops.send(record(UmsWireCodec.USAGE_DEDUPED, key, UmsWireCodec.USAGE_DEDUPED.encode(re)));
                }
            }
            if (!commit.isEmpty()) {
                ops.sendOffsetsToTransaction(commit, c.groupMetadata());
            }
            return null;
        });
    }

    private static ProducerRecord<String, byte[]> record(UmsWireCodec<?> codec, String key, byte[] value) {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>(codec.topic(), key, value);
        r.headers().add(UmsTopics.HEADER_SCHEMA, codec.schemaHeader().getBytes(StandardCharsets.US_ASCII));
        return r;
    }
}

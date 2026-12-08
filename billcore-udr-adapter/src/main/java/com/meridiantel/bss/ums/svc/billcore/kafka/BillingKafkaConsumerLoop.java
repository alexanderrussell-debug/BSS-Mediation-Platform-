package com.meridiantel.bss.ums.svc.billcore.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.meridiantel.bss.ums.avro.BillcoreFileEvent;
import com.meridiantel.bss.ums.avro.BillcoreStatus;
import com.meridiantel.bss.ums.avro.BillingFileEvent;
import com.meridiantel.bss.ums.avro.UsageBillingEvent;
import com.meridiantel.bss.ums.contract.BillingRecordMapper;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.svc.billcore.BillcoreProperties;
import com.meridiantel.bss.ums.svc.billcore.udr.BillcoreUdrService;
import com.meridiantel.bss.ums.svc.billcore.udr.BillingFileBatch;
import com.meridiantel.bss.ums.svc.billcore.udr.WrittenUdrFile;

/**
 * Consumes {@code usage.billing} and {@code usage.billing.files} with {@code isolation.level=read_committed},
 * reassembles each file's postpaid records in {@code recordIndex} order, writes the BillCore UDR v2 file,
 * and publishes {@code usage.billcore.files} + commits consumed offsets in one Kafka transaction
 * (read-process-write).
 */
@Component
public class BillingKafkaConsumerLoop implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(BillingKafkaConsumerLoop.class);
    private static final List<String> INPUT_TOPICS =
            List.of(UmsTopics.USAGE_BILLING, UmsTopics.USAGE_BILLING_FILES);

    private final BillcoreProperties props;
    private final BillcoreUdrService udrService;
    private final KafkaTemplate<String, byte[]> template;
    private final String bootstrapServers;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile KafkaConsumer<String, byte[]> consumer;
    private Thread worker;

    public BillingKafkaConsumerLoop(
            BillcoreProperties props,
            BillcoreUdrService udrService,
            KafkaTemplate<String, byte[]> template,
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        this.props = props;
        this.udrService = udrService;
        this.template = template;
        this.bootstrapServers = bootstrapServers;
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        worker = new Thread(this::runLoop, "billcore-kafka-consumer");
        worker.start();
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        KafkaConsumer<String, byte[]> c = consumer;
        if (c != null) {
            c.wakeup();
        }
        if (worker != null) {
            try {
                worker.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    private void runLoop() {
        Map<String, InFlightBatch> inFlight = new LinkedHashMap<>();
        Map<TopicPartition, Long> lastConsumed = new HashMap<>();

        try (KafkaConsumer<String, byte[]> c = newConsumer()) {
            this.consumer = c;
            c.subscribe(INPUT_TOPICS, new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    if (partitions.isEmpty()) {
                        return;
                    }
                    partitions.forEach(lastConsumed::remove);
                    Iterator<Map.Entry<String, InFlightBatch>> it = inFlight.entrySet().iterator();
                    while (it.hasNext()) {
                        if (it.next().getValue().touchesAny(partitions)) {
                            it.remove();
                        }
                    }
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    // start from committed offsets
                }
            });

            while (running.get()) {
                ConsumerRecords<String, byte[]> polled = c.poll(Duration.ofMillis(props.pollTimeoutMs()));
                if (polled.isEmpty()) {
                    continue;
                }
                for (ConsumerRecord<String, byte[]> r : polled) {
                    TopicPartition tp = new TopicPartition(r.topic(), r.partition());
                    lastConsumed.put(tp, r.offset() + 1);
                    ingest(inFlight, tp, r);
                }

                List<String> completed = new ArrayList<>();
                for (Map.Entry<String, InFlightBatch> e : inFlight.entrySet()) {
                    if (e.getValue().isComplete()) {
                        completed.add(e.getKey());
                    }
                }
                for (String handoffId : completed) {
                    InFlightBatch batch = inFlight.remove(handoffId);
                    WrittenUdrFile written = udrService.writeBatch(batch.toBatch());
                    Map<TopicPartition, OffsetAndMetadata> offsets = safeOffsets(lastConsumed, inFlight);
                    publishAndCommit(c, written, offsets);
                }
            }
        } catch (WakeupException e) {
            if (running.get()) {
                log.error("billcore consumer woken unexpectedly", e);
            }
        } catch (Exception e) {
            log.error("billcore consumer loop stopped with error", e);
        } finally {
            this.consumer = null;
        }
    }

    private void ingest(Map<String, InFlightBatch> inFlight, TopicPartition tp, ConsumerRecord<String, byte[]> r) {
        if (UmsTopics.USAGE_BILLING.equals(r.topic())) {
            UsageBillingEvent e = UmsWireCodec.USAGE_BILLING.decode(r.value());
            InFlightBatch b = inFlight.computeIfAbsent(e.getHandoffId(), InFlightBatch::new);
            b.noteOffset(tp, r.offset());
            b.addRecord(e.getRecordIndex(), e.getFileRecordCount(), BillingRecordMapper.fromAvro(e.getRecord()));
        } else if (UmsTopics.USAGE_BILLING_FILES.equals(r.topic())) {
            BillingFileEvent e = UmsWireCodec.USAGE_BILLING_FILES.decode(r.value());
            InFlightBatch b = inFlight.computeIfAbsent(e.getHandoffId(), InFlightBatch::new);
            b.noteOffset(tp, r.offset());
            b.setFileEvent(e);
        }
    }

    private void publishAndCommit(
            KafkaConsumer<String, byte[]> c,
            WrittenUdrFile written,
            Map<TopicPartition, OffsetAndMetadata> offsets) {
        String key = UmsTopics.key(written.sourceStream(), written.sourceFile());
        BillcoreFileEvent event = BillcoreFileEvent.newBuilder()
                .setHandoffId(written.handoffId())
                .setSourceStream(written.sourceStream())
                .setSourceFile(written.sourceFile())
                .setFileSeq(written.fileSeq())
                .setOutputFile(written.outputFile())
                .setRecordCount(written.recordCount())
                .setStatus(toAvroStatus(written.outcome()))
                .setError(written.error())
                .build();
        ProducerRecord<String, byte[]> out = new ProducerRecord<>(
                UmsTopics.USAGE_BILLCORE_FILES, key, UmsWireCodec.USAGE_BILLCORE_FILES.encode(event));
        out.headers().add(UmsTopics.HEADER_SCHEMA,
                UmsWireCodec.USAGE_BILLCORE_FILES.schemaHeader().getBytes(StandardCharsets.US_ASCII));

        template.executeInTransaction(ops -> {
            ops.send(out);
            if (!offsets.isEmpty()) {
                ops.sendOffsetsToTransaction(offsets, c.groupMetadata());
            }
            return null;
        });
    }

    /**
     * Never advance a partition's committed offset past the first offset of any still-incomplete
     * batch on that partition.
     */
    private static Map<TopicPartition, OffsetAndMetadata> safeOffsets(
            Map<TopicPartition, Long> lastConsumed, Map<String, InFlightBatch> remaining) {
        Map<TopicPartition, OffsetAndMetadata> result = new HashMap<>();
        for (Map.Entry<TopicPartition, Long> e : lastConsumed.entrySet()) {
            TopicPartition tp = e.getKey();
            long safe = e.getValue();
            for (InFlightBatch b : remaining.values()) {
                Long first = b.firstOffset(tp);
                if (first != null && first < safe) {
                    safe = first;
                }
            }
            result.put(tp, new OffsetAndMetadata(safe));
        }
        return result;
    }

    private static BillcoreStatus toAvroStatus(WrittenUdrFile.Outcome o) {
        return switch (o) {
            case WRITTEN -> BillcoreStatus.WRITTEN;
            case EMPTY -> BillcoreStatus.EMPTY;
            case FAILED -> BillcoreStatus.FAILED;
        };
    }

    private KafkaConsumer<String, byte[]> newConsumer() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, props.consumerGroup());
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer());
    }

    private static final class InFlightBatch {
        private final String handoffId;
        private final Map<TopicPartition, Long> firstOffsets = new HashMap<>();
        private UsageRecord[] byIndex;
        private int received;
        private BillingFileEvent fileEvent;

        InFlightBatch(String handoffId) {
            this.handoffId = handoffId;
        }

        void noteOffset(TopicPartition tp, long offset) {
            firstOffsets.merge(tp, offset, Math::min);
        }

        Long firstOffset(TopicPartition tp) {
            return firstOffsets.get(tp);
        }

        boolean touchesAny(Collection<TopicPartition> tps) {
            for (TopicPartition tp : tps) {
                if (firstOffsets.containsKey(tp)) {
                    return true;
                }
            }
            return false;
        }

        void addRecord(int index, int count, UsageRecord u) {
            if (byIndex == null) {
                byIndex = new UsageRecord[count];
            }
            if (count != byIndex.length || index < 0 || index >= count) {
                throw new IllegalStateException("inconsistent usage.billing events for " + handoffId
                        + ": record " + index + " of " + count + " (expected " + byIndex.length + ")");
            }
            if (byIndex[index] == null) {
                received++;
            }
            byIndex[index] = u;
        }

        void setFileEvent(BillingFileEvent e) {
            this.fileEvent = e;
        }

        boolean isComplete() {
            return fileEvent != null && received == fileEvent.getRecordCount();
        }

        BillingFileBatch toBatch() {
            List<UsageRecord> records = new ArrayList<>(received);
            for (int i = 0; i < received; i++) {
                records.add(byIndex[i]);
            }
            return new BillingFileBatch(handoffId, fileEvent.getSourceStream(), fileEvent.getSourceFile(),
                    fileEvent.getTimezone(), records);
        }
    }
}

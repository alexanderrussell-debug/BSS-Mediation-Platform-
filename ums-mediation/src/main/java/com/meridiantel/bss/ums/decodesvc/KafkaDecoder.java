package com.meridiantel.bss.ums.decodesvc;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.meridiantel.bss.ums.avro.DecodeStatus;
import com.meridiantel.bss.ums.avro.DecodedFileEvent;
import com.meridiantel.bss.ums.avro.UsageRawEvent;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;
import com.meridiantel.bss.ums.contract.DecoderHandoff;
import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.contract.UmsWireCodec;
import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.decode.Decoder;

/**
 * {@link Decoder} backed by decoder-svc: hands the file off to the decoder inbox and returns the
 * records decoder-svc publishes for that hand-off, in decoder order - usage.raw and usage.rejected
 * (R00, still carrying extra DECODE_ERROR, so RecordValidator rejects them with the same text),
 * until the file's usage.files event. The rest of the chain is unchanged.
 * <p>
 * The consumer is positioned at the end of the topics before the hand-off, so it sees exactly
 * this hand-off's committed events; no consumer group or offset is kept (the monolith is not
 * the long-term consumer of these topics). A FAILED file or a timeout is an IOException, like an
 * unreadable file in local mode: the file goes to error/.
 */
public class KafkaDecoder implements Decoder {

    private static final Logger log = LoggerFactory.getLogger(KafkaDecoder.class);
    private static final List<String> TOPICS =
            List.of(UmsTopics.USAGE_RAW, UmsTopics.USAGE_REJECTED, UmsTopics.USAGE_FILES);

    private final String bootstrapServers;
    private final File inbox;
    private final Duration timeout;

    public KafkaDecoder(String bootstrapServers, File inbox, Duration timeout) {
        this.bootstrapServers = bootstrapServers;
        this.inbox = inbox;
        this.timeout = timeout;
    }

    @Override
    public List decode(File file, StreamConfig cfg) throws IOException {
        long deadline = nowMs() + timeout.toMillis();
        try (KafkaConsumer<String, byte[]> consumer = newConsumer(cfg.getName())) {
            List<TopicPartition> tps = partitions(consumer, deadline);
            consumer.assign(tps);
            consumer.seekToEnd(tps);
            tps.forEach(consumer::position);

            if (!inbox.isDirectory() && !inbox.mkdirs()) {
                throw new IOException("cannot create decoder inbox " + inbox);
            }
            String handoffId = UUID.randomUUID().toString();
            DecoderHandoff handoff = DecoderHandoff.write(inbox, handoffId, cfg, file);
            log.info("{}: {} handed off to decoder-svc ({})", cfg.getName(), file.getName(), handoffId);

            Collected c = new Collected();
            while (!c.complete()) {
                long left = deadline - nowMs();
                if (left <= 0) {
                    // not picked up yet: withdraw it so a late decode does not publish an orphan
                    if (handoff.dir().isDirectory()) {
                        DecoderHandoff.delete(handoff.dir());
                    }
                    throw new IOException("decoder-svc did not decode " + file.getName() + " within " + timeout
                            + " (handoff " + handoffId + ")");
                }
                for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(Math.min(left, 200)))) {
                    c.add(r, handoffId);
                }
            }
            if (c.done.getStatus() == DecodeStatus.FAILED) {
                throw new IOException(c.done.getError());
            }
            return c.records();
        }
    }

    private KafkaConsumer<String, byte[]> newConsumer(String stream) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, "ums-mediation-" + stream);
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer());
    }

    /** decoder-svc creates the topics; wait for them (e.g. both started by docker compose). */
    private List<TopicPartition> partitions(KafkaConsumer<String, byte[]> consumer, long deadline) throws IOException {
        List<TopicPartition> tps = new ArrayList<>();
        for (String t : TOPICS) {
            List<PartitionInfo> parts = null;
            while (parts == null || parts.isEmpty()) {
                long left = deadline - nowMs();
                if (left <= 0) {
                    throw new IOException("Kafka topic " + t + " not available at " + bootstrapServers);
                }
                try {
                    parts = consumer.partitionsFor(t, Duration.ofMillis(Math.min(left, 5000)));
                } catch (org.apache.kafka.common.errors.TimeoutException e) {
                    parts = null;
                }
                if (parts == null || parts.isEmpty()) {
                    sleep(Math.min(left, 500));
                }
            }
            for (PartitionInfo pi : parts) {
                tps.add(new TopicPartition(t, pi.partition()));
            }
        }
        return tps;
    }

    /**
     * Monotonic: the golden-master harness freezes the wall clock (libfaketime) and only leaves
     * the monotonic clock running.
     */
    private static long nowMs() {
        return System.nanoTime() / 1_000_000L;
    }

    private static void sleep(long ms) throws IOException {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted waiting for decoder-svc", e);
        }
    }

    /** One hand-off's events; the three topics are consumed independently, so arrival order varies. */
    private static final class Collected {
        private UsageRecord[] byIndex;
        private int received;
        private DecodedFileEvent done;

        void add(ConsumerRecord<String, byte[]> r, String handoffId) throws IOException {
            switch (r.topic()) {
                case UmsTopics.USAGE_RAW -> {
                    UsageRawEvent e = UmsWireCodec.USAGE_RAW.decode(r.value());
                    if (handoffId.equals(e.getHandoffId())) {
                        put(e.getRecordIndex(), e.getFileRecordCount(), UsageRecordMapper.fromAvro(e.getRecord()));
                    }
                }
                case UmsTopics.USAGE_REJECTED -> {
                    UsageRejectedEvent e = UmsWireCodec.USAGE_REJECTED.decode(r.value());
                    if (handoffId.equals(e.getHandoffId())) {
                        put(e.getRecordIndex(), e.getFileRecordCount(), UsageRecordMapper.fromAvro(e.getRecord()));
                    }
                }
                default -> {
                    DecodedFileEvent e = UmsWireCodec.USAGE_FILES.decode(r.value());
                    if (handoffId.equals(e.getHandoffId())) {
                        done = e;
                    }
                }
            }
        }

        private void put(int index, int count, UsageRecord u) throws IOException {
            if (byIndex == null) {
                byIndex = new UsageRecord[count];
            }
            if (count != byIndex.length || index < 0 || index >= count) {
                throw new IOException("inconsistent decoder-svc events: record " + index + " of " + count
                        + " (expected " + byIndex.length + ")");
            }
            if (byIndex[index] == null) {
                received++;
            }
            byIndex[index] = u;
        }

        boolean complete() {
            return done != null && received == done.getRecordCount() + done.getRejectedCount();
        }

        List<UsageRecord> records() {
            List<UsageRecord> l = new ArrayList<>(received);
            for (int i = 0; i < received; i++) {
                l.add(byIndex[i]);
            }
            return l;
        }
    }
}

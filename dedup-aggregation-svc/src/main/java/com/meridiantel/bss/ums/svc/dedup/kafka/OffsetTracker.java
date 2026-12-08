package com.meridiantel.bss.ums.svc.dedup.kafka;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Which consumed offsets may be committed. A usage.normalized record of a file that is not finished
 * yet holds back its partition, so after a restart the file is read again from the start.
 */
final class OffsetTracker {

    private final Map<TopicPartition, Long> next = new HashMap<>();
    private final Map<String, Map<TopicPartition, Long>> holds = new HashMap<>();

    void consumed(TopicPartition tp, long offset) {
        next.merge(tp, offset + 1, Math::max);
    }

    void hold(String fileId, TopicPartition tp, long offset) {
        holds.computeIfAbsent(fileId, k -> new HashMap<>()).merge(tp, offset, Math::min);
    }

    void release(Set<String> fileIds) {
        fileIds.forEach(holds::remove);
    }

    Map<TopicPartition, OffsetAndMetadata> committable() {
        Map<TopicPartition, Long> safe = new HashMap<>(next);
        for (Map<TopicPartition, Long> h : holds.values()) {
            for (Map.Entry<TopicPartition, Long> e : h.entrySet()) {
                safe.merge(e.getKey(), e.getValue(), Math::min);
            }
        }
        Map<TopicPartition, OffsetAndMetadata> out = new HashMap<>();
        safe.forEach((tp, o) -> out.put(tp, new OffsetAndMetadata(o)));
        return out;
    }

    void clear() {
        next.clear();
        holds.clear();
    }
}

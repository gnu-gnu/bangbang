package com.gnu.bangbang.ir;

import java.util.List;
import java.util.Map;

/**
 * 단일 topic-partition의 전체 데이터를 담는 최상위 IR.
 */
public final class PartitionData {

    private final String topic;
    private final int partition;
    private final List<SegmentData> segments;
    private final List<LeaderEpochEntry> leaderEpochs;
    private final Map<Long, ProducerState> producerStates;

    public PartitionData(String topic, int partition, List<SegmentData> segments,
                         List<LeaderEpochEntry> leaderEpochs,
                         Map<Long, ProducerState> producerStates) {
        this.topic = topic;
        this.partition = partition;
        this.segments = List.copyOf(segments);
        this.leaderEpochs = List.copyOf(leaderEpochs);
        this.producerStates = Map.copyOf(producerStates);
    }

    public String topic() {
        return topic;
    }

    public int partition() {
        return partition;
    }

    public List<SegmentData> segments() {
        return segments;
    }

    public List<LeaderEpochEntry> leaderEpochs() {
        return leaderEpochs;
    }

    public Map<Long, ProducerState> producerStates() {
        return producerStates;
    }

    @Override
    public String toString() {
        return "PartitionData{topic='" + topic + "', partition=" + partition +
                ", segments=" + segments.size() + "}";
    }
}

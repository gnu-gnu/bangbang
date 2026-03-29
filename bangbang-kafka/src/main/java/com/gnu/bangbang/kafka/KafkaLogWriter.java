package com.gnu.bangbang.kafka;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.SegmentData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * PartitionData IR을 Kafka 로그 디렉토리 구조로 기록한다.
 */
public class KafkaLogWriter {

    private static final Logger log = LoggerFactory.getLogger(KafkaLogWriter.class);

    private final SegmentFileWriter segmentWriter = new SegmentFileWriter();
    private final CheckpointWriter checkpointWriter = new CheckpointWriter();

    /**
     * 여러 partition을 한 번에 기록한다.
     */
    public void writeAll(List<PartitionData> partitions, Path outputDir) throws IOException {
        for (PartitionData pd : partitions) {
            writePartition(pd, outputDir);
        }
        log.info("Wrote {} partitions to {}", partitions.size(), outputDir);
    }

    /**
     * 단일 partition을 디렉토리로 기록한다.
     * 디렉토리명: <topic>-<partition>
     */
    public void writePartition(PartitionData partition, Path outputDir) throws IOException {
        Path partitionDir = outputDir.resolve(partition.topic() + "-" + partition.partition());
        if (!partitionDir.toAbsolutePath().normalize().startsWith(outputDir.toAbsolutePath().normalize())) {
            throw new IOException("Topic name escapes output directory: " + partition.topic());
        }
        Files.createDirectories(partitionDir);

        for (SegmentData segment : partition.segments()) {
            segmentWriter.writeSegment(segment, partitionDir);
        }

        checkpointWriter.writeLeaderEpochCheckpoint(
                partition.leaderEpochs(), partitionDir.resolve("leader-epoch-checkpoint"));

        log.info("Wrote partition {}-{}: {} segments to {}",
                partition.topic(), partition.partition(),
                partition.segments().size(), partitionDir);
    }
}

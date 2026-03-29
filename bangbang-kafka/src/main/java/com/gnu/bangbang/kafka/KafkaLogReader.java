package com.gnu.bangbang.kafka;

import com.gnu.bangbang.ir.LeaderEpochEntry;
import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.SegmentData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Kafka 데이터 디렉토리를 스캔하여 PartitionData IR 리스트로 변환한다.
 */
public class KafkaLogReader {

    private static final Logger log = LoggerFactory.getLogger(KafkaLogReader.class);

    // topic-partition 디렉토리 패턴: <topic>-<partition>
    private static final Pattern PARTITION_DIR_PATTERN = Pattern.compile("^(.+)-(\\d+)$");

    // 세그먼트 .log 파일 패턴: 00000000000000000000.log
    private static final Pattern SEGMENT_LOG_PATTERN = Pattern.compile("^(\\d{20})\\.log$");

    private final SegmentFileReader segmentReader = new SegmentFileReader();
    private final CheckpointReader checkpointReader = new CheckpointReader();

    /**
     * Kafka 데이터 디렉토리 전체를 스캔하여 모든 partition 데이터를 읽는다.
     */
    public List<PartitionData> readAll(Path kafkaDataDir) throws IOException {
        List<PartitionData> results = new ArrayList<>();

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(kafkaDataDir)) {
            for (Path entry : stream) {
                if (!Files.isDirectory(entry)) continue;

                String dirName = entry.getFileName().toString();
                Matcher m = PARTITION_DIR_PATTERN.matcher(dirName);
                if (!m.matches()) continue;

                String topic = m.group(1);
                int partition = Integer.parseInt(m.group(2));

                log.info("Reading partition: {}-{}", topic, partition);
                PartitionData pd = readPartition(entry, topic, partition);
                results.add(pd);
            }
        }

        log.info("Read {} partitions from {}", results.size(), kafkaDataDir);
        return results;
    }

    /**
     * 단일 partition 디렉토리를 읽어 PartitionData로 변환한다.
     */
    public PartitionData readPartition(Path partitionDir, String topic, int partition) throws IOException {
        // 세그먼트 파일들을 baseOffset 기준으로 정렬
        TreeMap<Long, Path> segmentFiles = new TreeMap<>();

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(partitionDir, "*.log")) {
            for (Path logFile : stream) {
                Matcher m = SEGMENT_LOG_PATTERN.matcher(logFile.getFileName().toString());
                if (m.matches()) {
                    long baseOffset = Long.parseLong(m.group(1));
                    segmentFiles.put(baseOffset, logFile);
                }
            }
        }

        // 각 세그먼트 파싱
        List<SegmentData> segments = new ArrayList<>();
        for (Map.Entry<Long, Path> entry : segmentFiles.entrySet()) {
            long baseOffset = entry.getKey();
            Path logFile = entry.getValue();

            // path traversal 방지: symlink 해제 후 파티션 디렉토리 안에 있는지 확인
            if (!logFile.toRealPath().startsWith(partitionDir.toRealPath())) {
                log.warn("Skipping file outside partition dir: {}", logFile);
                continue;
            }

            String baseName = logFile.toString().replace(".log", "");

            Path indexFile = Path.of(baseName + ".index");
            Path timeIndexFile = Path.of(baseName + ".timeindex");
            Path txnIndexFile = Path.of(baseName + ".txnindex");

            SegmentData segment = segmentReader.readSegment(
                    baseOffset, logFile, indexFile, timeIndexFile,
                    txnIndexFile.toFile().exists() ? txnIndexFile : null
            );
            segments.add(segment);
        }

        // leader-epoch-checkpoint
        List<LeaderEpochEntry> leaderEpochs = checkpointReader
                .readLeaderEpochCheckpoint(partitionDir.resolve("leader-epoch-checkpoint"));

        log.info("Partition {}-{}: {} segments, {} leader epochs",
                topic, partition, segments.size(), leaderEpochs.size());

        return new PartitionData(topic, partition, segments, leaderEpochs,
                Collections.emptyMap());
    }
}

package com.gnu.bangbang.cli;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.kafka.KafkaLogWriter;
import com.gnu.bangbang.s3stream.KRaftMetadataParser;
import com.gnu.bangbang.s3stream.S3Config;
import com.gnu.bangbang.s3stream.S3StreamReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 전체 파이프라인 E2E:
 *   KRaft metadata → stream→topic 매핑
 *   S3 WAL → IR (with topic names)
 *   IR → Kafka Log
 */
class S3ToKafkaWithMappingTest {

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_INTEGRATION_TESTS", matches = "true")
    void fullPipeline(@TempDir Path tempDir) throws Exception {
        // 1. KRaft metadata에서 stream → topic 매핑 추출
        KRaftMetadataParser kraftParser = new KRaftMetadataParser();
        kraftParser.parseFromContainer("bb-automq",
                "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log");

        Map<Long, S3StreamReader.StreamMapping> mapping = kraftParser.getStreamToTopicMapping();
        System.out.println("Stream mappings: " + mapping.size());

        // 2. S3에서 WAL 읽기 (매핑 적용)
        S3Config config = S3Config.localMinIO("minioadmin", "minioadmin");
        try (S3StreamReader reader = new S3StreamReader(config)) {
            List<PartitionData> partitions = reader.readAll(mapping);

            // 3. 이제 topic 이름이 올바르게 매핑되었는지 확인
            System.out.println("\n=== Converted partitions ===");
            for (PartitionData pd : partitions) {
                int batches = pd.segments().stream().mapToInt(s -> s.records().size()).sum();
                System.out.printf("  %s-%d: %d batches%n", pd.topic(), pd.partition(), batches);
            }

            // test-topic 또는 convert-test가 이름으로 나와야 함 (stream-N이 아니라)
            boolean hasRealTopicName = partitions.stream()
                    .anyMatch(pd -> !pd.topic().startsWith("stream-"));
            assertTrue(hasRealTopicName, "Should have partitions with real topic names (not stream-N)");

            // 4. Kafka Log로 기록
            KafkaLogWriter writer = new KafkaLogWriter();
            writer.writeAll(partitions, tempDir);

            // 5. 결과 검증
            for (PartitionData pd : partitions) {
                if (pd.topic().startsWith("__")) continue; // internal topics skip
                Path partDir = tempDir.resolve(pd.topic() + "-" + pd.partition());
                if (!partDir.toFile().exists()) continue;

                long logSize = partDir.toFile().listFiles((d, name) -> name.endsWith(".log"))[0].length();
                assertTrue(logSize > 0, pd.topic() + " .log should not be empty");
            }
        }

        System.out.println("\n=== Full pipeline PASSED: KRaft → S3 WAL → Kafka Log ===");
    }
}

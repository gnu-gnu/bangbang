package com.gnu.bangbang.cli;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.kafka.KafkaLogWriter;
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
 * 실제 AutoMQ S3 WAL → Kafka Log 변환 E2E 테스트.
 */
class S3ToKafkaTest {

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_INTEGRATION_TESTS", matches = "true")
    void realAutomqWalToKafkaLog(@TempDir Path tempDir) throws Exception {
        S3Config config = S3Config.localMinIO("minioadmin", "minioadmin");

        // Step 1: S3에서 WAL 읽기
        try (S3StreamReader s3Reader = new S3StreamReader(config)) {
            Map<Long, List<RawRecordBatch>> byStream = s3Reader.readRawByStream();

            System.out.println("=== Streams found in S3 ===");
            for (Map.Entry<Long, List<RawRecordBatch>> entry : byStream.entrySet()) {
                long streamId = entry.getKey();
                List<RawRecordBatch> batches = entry.getValue();
                System.out.printf("  Stream %d: %d batches%n", streamId, batches.size());
                batches.stream().limit(3).forEach(b ->
                        System.out.printf("    offset=%d..%d, size=%d%n",
                                b.baseOffset(), b.lastOffset(), b.sizeInBytes()));
            }

            assertFalse(byStream.isEmpty(), "Should find streams in S3");

            // Step 2: IR → Kafka Log
            List<PartitionData> partitions = s3Reader.readAll(null);
            KafkaLogWriter writer = new KafkaLogWriter();
            writer.writeAll(partitions, tempDir);

            // Step 3: 결과 검증
            for (PartitionData pd : partitions) {
                Path partDir = tempDir.resolve(pd.topic() + "-" + pd.partition());
                assertTrue(partDir.toFile().exists(), "Partition dir should exist: " + partDir);

                Path logFile = partDir.resolve("00000000000000000000.log");
                if (pd.segments().stream().anyMatch(s -> s.baseOffset() != 0)) {
                    // baseOffset이 0이 아닌 경우
                    logFile = partDir.toFile().listFiles((d, name) -> name.endsWith(".log"))[0].toPath();
                }
                assertTrue(logFile.toFile().exists(), ".log file should exist");
                assertTrue(logFile.toFile().length() > 0, ".log file should not be empty");

                int totalBatches = pd.segments().stream().mapToInt(s -> s.records().size()).sum();
                System.out.printf("  Written: %s-%d → %d batches, .log size=%d bytes%n",
                        pd.topic(), pd.partition(), totalBatches, logFile.toFile().length());
            }
        }

        System.out.println("=== S3 WAL → Kafka Log conversion PASSED ===");
    }
}

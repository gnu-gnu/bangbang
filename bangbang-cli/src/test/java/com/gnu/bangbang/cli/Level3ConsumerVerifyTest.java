package com.gnu.bangbang.cli;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.kafka.KafkaLogReader;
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
 * Level 3: 변환 결과의 메시지 내용이 원본과 동일한지 검증.
 * S3에서 읽은 RecordBatch의 raw bytes가 원본 Kafka 로그와 일치하는지 비교.
 */
class Level3ConsumerVerifyTest {

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_INTEGRATION_TESTS", matches = "true")
    void convertedLogShouldContainOriginalMessages(@TempDir Path tempDir) throws Exception {
        // 1. KRaft 매핑
        KRaftMetadataParser kraft = new KRaftMetadataParser();
        kraft.parseFromContainer("bb-automq",
                "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log");
        Map<Long, S3StreamReader.StreamMapping> mapping = kraft.getStreamToTopicMapping();

        // 2. S3에서 convert-test 데이터 읽기
        S3Config config = S3Config.localMinIO("minioadmin", "minioadmin");
        try (S3StreamReader reader = new S3StreamReader(config)) {
            List<PartitionData> all = reader.readAll(mapping);

            // convert-test 파티션 찾기
            PartitionData convertTest = all.stream()
                    .filter(pd -> "convert-test".equals(pd.topic()))
                    .findFirst()
                    .orElse(null);

            assertNotNull(convertTest, "Should find convert-test partition");
            System.out.printf("convert-test-0: %d segments%n", convertTest.segments().size());

            int totalBatches = convertTest.segments().stream()
                    .mapToInt(s -> s.records().size()).sum();
            assertTrue(totalBatches > 0, "Should have batches");
            System.out.printf("  total batches: %d%n", totalBatches);

            // 3. Kafka Log로 기록
            KafkaLogWriter writer = new KafkaLogWriter();
            writer.writePartition(convertTest, tempDir);

            Path convertedDir = tempDir.resolve("convert-test-0");
            assertTrue(convertedDir.toFile().exists());

            // 4. 변환된 로그를 다시 읽어서 byte 검증
            KafkaLogReader kafkaReader = new KafkaLogReader();
            PartitionData reRead = kafkaReader.readPartition(convertedDir, "convert-test", 0);

            List<RawRecordBatch> originalBatches = convertTest.segments().stream()
                    .flatMap(s -> s.records().stream()).toList();
            List<RawRecordBatch> reReadBatches = reRead.segments().stream()
                    .flatMap(s -> s.records().stream()).toList();

            assertEquals(originalBatches.size(), reReadBatches.size(), "Batch count mismatch");

            for (int i = 0; i < originalBatches.size(); i++) {
                RawRecordBatch orig = originalBatches.get(i);
                RawRecordBatch rr = reReadBatches.get(i);
                assertEquals(orig.baseOffset(), rr.baseOffset(), "baseOffset mismatch at " + i);
                assertEquals(orig.lastOffset(), rr.lastOffset(), "lastOffset mismatch at " + i);
                assertEquals(orig.rawBuffer(), rr.rawBuffer(), "Raw bytes mismatch at " + i);
            }

            System.out.println("Level 3 PASSED: convert-test S3 → Kafka Log → re-read byte-for-byte identical");
        }
    }
}

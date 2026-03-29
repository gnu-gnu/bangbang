package com.gnu.bangbang.kafka;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.ir.SegmentData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 실제 Kafka 로그 파일을 사용한 KafkaLogReader 테스트.
 * docker cp로 추출한 테스트 데이터가 /tmp/kafka-test-data에 있어야 한다.
 */
class KafkaLogReaderTest {

    private static final Path TEST_DATA_DIR = Path.of("/tmp/kafka-test-data");
    private static final Path TEST_PARTITION_DIR = TEST_DATA_DIR.resolve("test-topic-0");

    static boolean testDataExists() {
        return Files.exists(TEST_PARTITION_DIR.resolve("00000000000000000000.log"));
    }

    @Test
    @EnabledIf("testDataExists")
    void readPartition_shouldParseTestTopic() throws Exception {
        KafkaLogReader reader = new KafkaLogReader();
        PartitionData pd = reader.readPartition(TEST_PARTITION_DIR, "test-topic", 0);

        assertEquals("test-topic", pd.topic());
        assertEquals(0, pd.partition());
        assertFalse(pd.segments().isEmpty(), "Should have at least one segment");

        SegmentData segment = pd.segments().get(0);
        assertEquals(0, segment.baseOffset());
        assertFalse(segment.records().isEmpty(), "Should have at least one batch");
        assertTrue(segment.byteSize() > 0);

        // RecordBatch raw bytes가 존재하는지 확인
        for (RawRecordBatch batch : segment.records()) {
            assertTrue(batch.sizeInBytes() > 0);
            assertNotNull(batch.rawBuffer());
            assertEquals(batch.sizeInBytes(), batch.rawBuffer().remaining());
            System.out.printf("Batch: baseOffset=%d, lastOffset=%d, size=%d, magic=%d%n",
                    batch.baseOffset(), batch.lastOffset(), batch.sizeInBytes(), batch.magic());
        }

        // leader-epoch-checkpoint
        assertFalse(pd.leaderEpochs().isEmpty(), "Should have leader epoch entries");
        System.out.printf("Partition %s-%d: %d segments, %d batches, %d leader epochs%n",
                pd.topic(), pd.partition(), pd.segments().size(),
                pd.segments().stream().mapToInt(s -> s.records().size()).sum(),
                pd.leaderEpochs().size());
    }

    @Test
    @EnabledIf("testDataExists")
    void readAll_shouldFindPartitions() throws Exception {
        KafkaLogReader reader = new KafkaLogReader();
        List<PartitionData> partitions = reader.readAll(TEST_DATA_DIR);

        assertFalse(partitions.isEmpty());
        System.out.printf("Found %d partitions%n", partitions.size());
        for (PartitionData pd : partitions) {
            System.out.printf("  %s-%d: %d segments%n", pd.topic(), pd.partition(), pd.segments().size());
        }
    }
}

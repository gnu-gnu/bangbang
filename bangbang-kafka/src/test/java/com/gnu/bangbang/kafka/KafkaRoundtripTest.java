package com.gnu.bangbang.kafka;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.ir.SegmentData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka Log → IR → Kafka Log roundtrip 테스트.
 * .log 파일의 RecordBatch raw bytes가 byte-for-byte 동일한지 검증한다.
 */
class KafkaRoundtripTest {

    private static final Path TEST_DATA_DIR = Path.of("/tmp/kafka-test-data");
    private static final Path TEST_PARTITION_DIR = TEST_DATA_DIR.resolve("test-topic-0");

    static boolean testDataExists() {
        return Files.exists(TEST_PARTITION_DIR.resolve("00000000000000000000.log"));
    }

    @Test
    @EnabledIf("testDataExists")
    void roundtrip_shouldPreserveRecordBatchBytes(@TempDir Path tempDir) throws Exception {
        KafkaLogReader reader = new KafkaLogReader();
        KafkaLogWriter writer = new KafkaLogWriter();

        // Step 1: 원본 읽기
        PartitionData original = reader.readPartition(TEST_PARTITION_DIR, "test-topic", 0);

        // Step 2: IR → 파일로 쓰기
        writer.writePartition(original, tempDir);

        // Step 3: 다시 읽기
        Path writtenDir = tempDir.resolve("test-topic-0");
        PartitionData roundtripped = reader.readPartition(writtenDir, "test-topic", 0);

        // 검증: segment 개수
        assertEquals(original.segments().size(), roundtripped.segments().size(),
                "Segment count mismatch");

        // 검증: 각 segment의 batch bytes가 byte-for-byte 동일
        for (int s = 0; s < original.segments().size(); s++) {
            SegmentData origSeg = original.segments().get(s);
            SegmentData rtSeg = roundtripped.segments().get(s);

            assertEquals(origSeg.baseOffset(), rtSeg.baseOffset(), "Segment baseOffset mismatch");
            assertEquals(origSeg.records().size(), rtSeg.records().size(),
                    "Batch count mismatch in segment " + origSeg.baseOffset());

            for (int b = 0; b < origSeg.records().size(); b++) {
                RawRecordBatch origBatch = origSeg.records().get(b);
                RawRecordBatch rtBatch = rtSeg.records().get(b);

                assertEquals(origBatch.baseOffset(), rtBatch.baseOffset(), "Batch baseOffset mismatch");
                assertEquals(origBatch.lastOffset(), rtBatch.lastOffset(), "Batch lastOffset mismatch");
                assertEquals(origBatch.sizeInBytes(), rtBatch.sizeInBytes(), "Batch size mismatch");
                assertEquals(origBatch.magic(), rtBatch.magic(), "Batch magic mismatch");
                assertEquals(origBatch.maxTimestamp(), rtBatch.maxTimestamp(), "Batch maxTimestamp mismatch");

                // byte-for-byte 비교
                ByteBuffer origBuf = origBatch.rawBuffer();
                ByteBuffer rtBuf = rtBatch.rawBuffer();
                assertEquals(origBuf, rtBuf,
                        "RecordBatch raw bytes differ at batch baseOffset=" + origBatch.baseOffset());
            }
        }

        // 검증: leader epoch
        assertEquals(original.leaderEpochs().size(), roundtripped.leaderEpochs().size(),
                "Leader epoch count mismatch");
        for (int i = 0; i < original.leaderEpochs().size(); i++) {
            assertEquals(original.leaderEpochs().get(i), roundtripped.leaderEpochs().get(i),
                    "Leader epoch mismatch at index " + i);
        }

        // 검증: .log 파일 크기 동일
        Path origLog = TEST_PARTITION_DIR.resolve("00000000000000000000.log");
        Path rtLog = writtenDir.resolve("00000000000000000000.log");
        assertEquals(Files.size(origLog), Files.size(rtLog), ".log file size mismatch");

        System.out.println("Roundtrip test PASSED:");
        System.out.printf("  Segments: %d%n", original.segments().size());
        System.out.printf("  Total batches: %d%n",
                original.segments().stream().mapToInt(seg -> seg.records().size()).sum());
        System.out.printf("  .log file size: %d bytes%n", Files.size(origLog));
        System.out.printf("  Leader epochs: %d%n", original.leaderEpochs().size());
    }
}

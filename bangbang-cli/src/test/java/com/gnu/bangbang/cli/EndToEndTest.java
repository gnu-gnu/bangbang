package com.gnu.bangbang.cli;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.ir.SegmentData;
import com.gnu.bangbang.kafka.KafkaLogReader;
import com.gnu.bangbang.kafka.KafkaLogWriter;
import com.gnu.bangbang.s3stream.WalObjectBuilder;
import com.gnu.bangbang.s3stream.WalObjectParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * E2E 테스트: Kafka Log ↔ S3Stream WAL 양방향 변환.
 */
class EndToEndTest {

    private static final Path KAFKA_TEST_DATA = Path.of("/tmp/kafka-test-data");

    static boolean kafkaTestDataExists() {
        return Files.exists(KAFKA_TEST_DATA.resolve("test-topic-0/00000000000000000000.log"));
    }

    /**
     * Kafka Log → IR → S3Stream WAL → IR → Kafka Log
     * 전체 파이프라인 byte-for-byte 검증.
     */
    @Test
    @EnabledIf("kafkaTestDataExists")
    void kafkaToS3StreamToKafka_roundtrip(@TempDir Path tempDir) throws Exception {
        // Step 1: Kafka Log → IR
        KafkaLogReader kafkaReader = new KafkaLogReader();
        PartitionData original = kafkaReader.readPartition(
                KAFKA_TEST_DATA.resolve("test-topic-0"), "test-topic", 0);

        assertFalse(original.segments().isEmpty());
        int totalOrigBatches = original.segments().stream()
                .mapToInt(s -> s.records().size()).sum();
        System.out.printf("Original: %d segments, %d batches%n",
                original.segments().size(), totalOrigBatches);

        // Step 2: IR → S3Stream WAL (in-memory roundtrip, S3 없이)
        WalObjectBuilder walBuilder = new WalObjectBuilder();
        WalObjectParser walParser = new WalObjectParser();

        // 모든 segment의 batch를 하나의 WAL object로 변환
        List<RawRecordBatch> allBatches = original.segments().stream()
                .flatMap(s -> s.records().stream())
                .toList();

        byte[] walBytes = walBuilder.build(1L, 0L, allBatches, 0, 0);
        System.out.printf("WAL object: %d bytes%n", walBytes.length);

        // Step 3: S3Stream WAL → IR
        Map<Long, List<RawRecordBatch>> parsed = walParser.parse(walBytes);
        assertTrue(parsed.containsKey(1L));
        List<RawRecordBatch> recoveredBatches = parsed.get(1L);

        assertEquals(totalOrigBatches, recoveredBatches.size(),
                "Batch count should be preserved");

        // Step 4: IR → Kafka Log
        SegmentData recoveredSegment = new SegmentData(
                recoveredBatches.get(0).baseOffset(),
                recoveredBatches,
                List.of(), List.of(), List.of(),
                recoveredBatches.stream().mapToLong(RawRecordBatch::sizeInBytes).sum()
        );
        PartitionData recovered = new PartitionData("test-topic", 0,
                List.of(recoveredSegment), original.leaderEpochs(),
                Map.of());

        KafkaLogWriter kafkaWriter = new KafkaLogWriter();
        kafkaWriter.writePartition(recovered, tempDir);

        // Step 5: 다시 읽어서 byte-for-byte 비교
        Path writtenDir = tempDir.resolve("test-topic-0");
        PartitionData finalResult = kafkaReader.readPartition(writtenDir, "test-topic", 0);

        List<RawRecordBatch> origBatches = original.segments().stream()
                .flatMap(s -> s.records().stream()).toList();
        List<RawRecordBatch> finalBatches = finalResult.segments().stream()
                .flatMap(s -> s.records().stream()).toList();

        assertEquals(origBatches.size(), finalBatches.size());

        for (int i = 0; i < origBatches.size(); i++) {
            RawRecordBatch origBatch = origBatches.get(i);
            RawRecordBatch finalBatch = finalBatches.get(i);

            assertEquals(origBatch.baseOffset(), finalBatch.baseOffset(),
                    "baseOffset mismatch at batch " + i);
            assertEquals(origBatch.lastOffset(), finalBatch.lastOffset(),
                    "lastOffset mismatch at batch " + i);
            assertEquals(origBatch.rawBuffer(), finalBatch.rawBuffer(),
                    "Raw bytes mismatch at batch " + i);
        }

        // .log 파일 크기 비교
        Path origLog = KAFKA_TEST_DATA.resolve("test-topic-0/00000000000000000000.log");
        Path finalLog = writtenDir.resolve("00000000000000000000.log");
        assertEquals(Files.size(origLog), Files.size(finalLog),
                ".log file size should be identical");

        System.out.println("E2E roundtrip PASSED: Kafka → S3Stream → Kafka (byte-for-byte identical)");
    }
}

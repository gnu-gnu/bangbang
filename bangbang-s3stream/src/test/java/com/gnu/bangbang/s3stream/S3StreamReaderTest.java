package com.gnu.bangbang.s3stream;

import com.gnu.bangbang.ir.RawRecordBatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * AutoMQ의 S3(MinIO) WAL 오브젝트를 실제로 읽어보는 통합 테스트.
 * docker-compose 환경이 떠있어야 동작한다.
 * 환경변수 RUN_INTEGRATION_TESTS=true로 활성화.
 */
class S3StreamReaderTest {

    private S3StreamReader reader;

    @BeforeEach
    void setUp() {
        S3Config config = S3Config.localMinIO("minioadmin", "minioadmin");
        reader = new S3StreamReader(config);
    }

    @AfterEach
    void tearDown() {
        if (reader != null) reader.close();
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_INTEGRATION_TESTS", matches = "true")
    void readRawByStream_shouldFindStreams() {
        Map<Long, List<RawRecordBatch>> batchesByStream = reader.readRawByStream();

        assertFalse(batchesByStream.isEmpty(), "Should find at least one stream");

        for (Map.Entry<Long, List<RawRecordBatch>> entry : batchesByStream.entrySet()) {
            long streamId = entry.getKey();
            List<RawRecordBatch> batches = entry.getValue();
            System.out.printf("Stream %d: %d batches%n", streamId, batches.size());
            for (RawRecordBatch batch : batches) {
                System.out.printf("  Batch: baseOffset=%d, lastOffset=%d, size=%d, magic=%d%n",
                        batch.baseOffset(), batch.lastOffset(), batch.sizeInBytes(), batch.magic());
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_INTEGRATION_TESTS", matches = "true")
    void inventoryOnly_shouldListWalObjects() {
        S3Config config = S3Config.localMinIO("minioadmin", "minioadmin");
        S3ObjectInventory inventory = new S3ObjectInventory(config);

        List<S3ObjectInventory.WalObjectInfo> walObjects = inventory.listWalObjects("automq-data");
        assertFalse(walObjects.isEmpty(), "Should find WAL objects");

        System.out.printf("Found %d WAL objects%n", walObjects.size());
        walObjects.stream().limit(5).forEach(obj ->
                System.out.printf("  %s (%d bytes)%n", obj.key(), obj.size()));

        inventory.close();
    }
}

package com.gnu.bangbang.s3stream;

import com.gnu.bangbang.ir.RawRecordBatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class WalObjectParserTest {

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_INTEGRATION_TESTS", matches = "true")
    void parseSingleWalObject() {
        S3Config config = S3Config.localMinIO("minioadmin", "minioadmin");
        S3ObjectInventory inventory = new S3ObjectInventory(config);

        List<S3ObjectInventory.WalObjectInfo> walObjects = inventory.listWalObjects("automq-data");
        assertFalse(walObjects.isEmpty());

        // 큰 오브젝트 몇 개를 골라서 파싱
        WalObjectParser parser = new WalObjectParser();
        int parsed = 0;
        int totalBatches = 0;

        for (S3ObjectInventory.WalObjectInfo walObj : walObjects) {
            if (walObj.size() < 100) continue; // 너무 작은 건 스킵
            if (parsed >= 20) break;

            byte[] data = inventory.downloadObject("automq-data", walObj.key());
            Map<Long, List<RawRecordBatch>> result = parser.parse(data);

            if (!result.isEmpty()) {
                for (Map.Entry<Long, List<RawRecordBatch>> entry : result.entrySet()) {
                    System.out.printf("Object %s -> Stream %d: %d batches%n",
                            walObj.key(), entry.getKey(), entry.getValue().size());
                    for (RawRecordBatch batch : entry.getValue()) {
                        System.out.printf("  baseOffset=%d, lastOffset=%d, size=%d, magic=%d%n",
                                batch.baseOffset(), batch.lastOffset(), batch.sizeInBytes(), batch.magic());
                        totalBatches++;
                    }
                }
            }
            parsed++;
        }

        System.out.printf("Parsed %d objects, found %d total batches%n", parsed, totalBatches);
        inventory.close();
    }
}

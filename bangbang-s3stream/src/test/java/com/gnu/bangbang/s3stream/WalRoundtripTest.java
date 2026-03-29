package com.gnu.bangbang.s3stream;

import com.gnu.bangbang.ir.RawRecordBatch;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * WAL Builder → Parser roundtrip 테스트.
 * S3 없이 in-memory로 검증한다.
 */
class WalRoundtripTest {

    @Test
    void roundtrip_shouldPreserveBatchBytes() {
        // 테스트용 RecordBatch raw bytes 생성 (최소 Kafka v2 헤더 시뮬레이션)
        byte[] fakePayload = new byte[100];
        ByteBuffer buf = ByteBuffer.wrap(fakePayload);
        buf.putLong(0, 42L);       // baseOffset = 42
        buf.putInt(8, 96);          // batchLength
        buf.putInt(12, 0);          // partitionLeaderEpoch
        buf.put(16, (byte) 2);      // magic = 2
        buf.putInt(17, 0);          // crc
        buf.putShort(21, (short) 0); // attributes
        buf.putInt(23, 5);           // lastOffsetDelta = 5
        buf.putLong(27, 0L);        // firstTimestamp (offset 27, 8 bytes)
        buf.putLong(35, 1000L);     // maxTimestamp (offset 35, 8 bytes)

        RawRecordBatch original = new RawRecordBatch(42, 47, 100,
                ByteBuffer.wrap(fakePayload), 1000L, (byte) 2);

        // Build WAL object
        WalObjectBuilder builder = new WalObjectBuilder();
        byte[] walBytes = builder.build(1L, 0L, List.of(original), 0, 0);

        // Parse WAL object
        WalObjectParser parser = new WalObjectParser();
        Map<Long, List<RawRecordBatch>> result = parser.parse(walBytes);

        // 검증
        assertTrue(result.containsKey(1L), "Should contain stream 1");
        List<RawRecordBatch> batches = result.get(1L);
        assertEquals(1, batches.size());

        RawRecordBatch roundtripped = batches.get(0);
        assertEquals(original.baseOffset(), roundtripped.baseOffset());
        assertEquals(original.lastOffset(), roundtripped.lastOffset());
        assertEquals(original.sizeInBytes(), roundtripped.sizeInBytes());
        assertEquals(original.magic(), roundtripped.magic());
        assertEquals(original.maxTimestamp(), roundtripped.maxTimestamp());

        // byte-for-byte 비교
        assertEquals(original.rawBuffer(), roundtripped.rawBuffer(),
                "RecordBatch raw bytes should be identical after roundtrip");
    }

    @Test
    void roundtrip_multipleBatches() {
        List<RawRecordBatch> originals = List.of(
                makeFakeBatch(0, 9, 1000L),
                makeFakeBatch(10, 19, 2000L),
                makeFakeBatch(20, 29, 3000L)
        );

        WalObjectBuilder builder = new WalObjectBuilder();
        byte[] walBytes = builder.build(5L, 1L, originals, 0, 0);

        WalObjectParser parser = new WalObjectParser();
        Map<Long, List<RawRecordBatch>> result = parser.parse(walBytes);

        assertTrue(result.containsKey(5L));
        List<RawRecordBatch> batches = result.get(5L);
        assertEquals(3, batches.size());

        for (int i = 0; i < originals.size(); i++) {
            RawRecordBatch orig = originals.get(i);
            RawRecordBatch rt = batches.get(i);
            assertEquals(orig.baseOffset(), rt.baseOffset());
            assertEquals(orig.lastOffset(), rt.lastOffset());
            assertEquals(orig.rawBuffer(), rt.rawBuffer());
        }
    }

    private RawRecordBatch makeFakeBatch(long baseOffset, long lastOffset, long maxTimestamp) {
        int lastOffsetDelta = (int) (lastOffset - baseOffset);
        byte[] payload = new byte[80];
        ByteBuffer buf = ByteBuffer.wrap(payload);
        buf.putLong(0, baseOffset);
        buf.putInt(8, 76);
        buf.put(16, (byte) 2);
        buf.putInt(23, lastOffsetDelta);
        buf.putLong(35, maxTimestamp);
        return new RawRecordBatch(baseOffset, lastOffset, 80,
                ByteBuffer.wrap(payload), maxTimestamp, (byte) 2);
    }
}

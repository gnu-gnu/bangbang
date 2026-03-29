package com.gnu.bangbang.ir;

import java.nio.ByteBuffer;

/**
 * Kafka RecordBatch를 raw bytes로 보존하는 래퍼.
 * 양쪽 포맷(Kafka log, S3Stream) 모두 RecordBatch를 원자 단위로 사용하므로
 * 페이로드 변환 없이 envelope만 변환하면 된다.
 */
public final class RawRecordBatch {

    private final long baseOffset;
    private final long lastOffset;
    private final int sizeInBytes;
    private final ByteBuffer rawBuffer;
    private final long maxTimestamp;
    private final byte magic;

    public RawRecordBatch(long baseOffset, long lastOffset, int sizeInBytes,
                          ByteBuffer rawBuffer, long maxTimestamp, byte magic) {
        this.baseOffset = baseOffset;
        this.lastOffset = lastOffset;
        this.sizeInBytes = sizeInBytes;
        this.rawBuffer = rawBuffer.asReadOnlyBuffer();
        this.maxTimestamp = maxTimestamp;
        this.magic = magic;
    }

    public long baseOffset() {
        return baseOffset;
    }

    public long lastOffset() {
        return lastOffset;
    }

    public int sizeInBytes() {
        return sizeInBytes;
    }

    public ByteBuffer rawBuffer() {
        return rawBuffer.duplicate();
    }

    public long maxTimestamp() {
        return maxTimestamp;
    }

    public byte magic() {
        return magic;
    }

    @Override
    public String toString() {
        return "RawRecordBatch{baseOffset=" + baseOffset +
                ", lastOffset=" + lastOffset +
                ", size=" + sizeInBytes +
                ", magic=" + magic + "}";
    }
}

package com.gnu.bangbang.s3stream;

import com.gnu.bangbang.ir.RawRecordBatch;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.zip.CRC32;

/**
 * RawRecordBatch 리스트를 AutoMQ WAL 오브젝트 포맷으로 직렬화한다.
 *
 * WAL Object V1 format:
 *   [WALObjectHeader (48 bytes)]
 *   [Record0: RecordHeader(24) + StreamRecordBatch encoded]
 *   [Record1: RecordHeader(24) + StreamRecordBatch encoded]
 *   ...
 *
 * StreamRecordBatch encoded:
 *   magic(1)=0x22 + streamId(8) + epoch(8) + baseOffset(8) + count(4) + payloadLen(4) + payload
 */
public class WalObjectBuilder {

    private static final int WAL_MAGIC = 0xEDCBA987;
    private static final int WAL_HEADER_SIZE = 48; // V1
    private static final int RECORD_HEADER_SIZE = 24;
    private static final int RECORD_MAGIC_DATA = 0x87654321;
    private static final byte STREAM_RECORD_MAGIC = 0x22;

    /**
     * 단일 stream의 RecordBatch 리스트를 WAL 오브젝트 bytes로 빌드한다.
     *
     * @param streamId AutoMQ stream ID
     * @param epoch    leader epoch
     * @param batches  Kafka RecordBatch raw bytes
     * @param nodeId   broker node ID
     * @param walStartOffset WAL 내 시작 오프셋
     * @return WAL 오브젝트 raw bytes
     */
    public byte[] build(long streamId, long epoch, List<RawRecordBatch> batches,
                        int nodeId, long walStartOffset) {
        // 1. 각 batch를 StreamRecordBatch encoded + RecordHeader로 변환
        // 2. 전체 크기 계산
        int totalRecordSize = 0;
        for (RawRecordBatch batch : batches) {
            int srbEncodedSize = 1 + 8 + 8 + 8 + 4 + 4 + batch.sizeInBytes(); // 33 + payload
            totalRecordSize += RECORD_HEADER_SIZE + srbEncodedSize;
        }

        int totalSize = WAL_HEADER_SIZE + totalRecordSize;
        ByteBuf buf = Unpooled.buffer(totalSize);

        try {
            // WAL Header V1 (48 bytes)
            buf.writeInt(WAL_MAGIC);                      // magic
            buf.writeLong(walStartOffset);                 // startOffset
            buf.writeLong(totalRecordSize);                // length (records 부분 크기)
            buf.writeLong(0);                              // stickyRecordLength
            buf.writeInt(nodeId);                          // nodeId
            buf.writeLong(epoch);                          // epoch
            buf.writeLong(-1);                             // trimOffset (V1, -1 = not trimmed)

            // Records — 중간 버퍼 없이 직접 buf에 write
            long recordOffset = walStartOffset;
            for (RawRecordBatch batch : batches) {
                ByteBuffer payload = batch.rawBuffer();
                int payloadSize = payload.remaining();
                int srbEncodedSize = 33 + payloadSize;

                // Body CRC를 위해 StreamRecordBatch encoded 부분의 시작 위치 기록
                int srbStart = buf.writerIndex() + RECORD_HEADER_SIZE;

                // RecordHeader (24 bytes) — bodyCRC/headerCRC는 placeholder 후 덮어씀
                int headerStart = buf.writerIndex();
                buf.writeInt(RECORD_MAGIC_DATA);
                buf.writeInt(srbEncodedSize);
                buf.writeLong(recordOffset);
                int bodyCrcIdx = buf.writerIndex();
                buf.writeInt(0); // placeholder: bodyCRC
                int headerCrcIdx = buf.writerIndex();
                buf.writeInt(0); // placeholder: headerCRC

                // StreamRecordBatch encoded
                buf.writeByte(STREAM_RECORD_MAGIC);
                buf.writeLong(streamId);
                buf.writeLong(epoch);
                buf.writeLong(batch.baseOffset());
                buf.writeInt((int) (batch.lastOffset() - batch.baseOffset() + 1));
                buf.writeInt(payloadSize);
                buf.writeBytes(payload);

                // Body CRC 계산 후 채우기
                byte[] bodyBytes = new byte[srbEncodedSize];
                buf.getBytes(srbStart, bodyBytes);
                buf.setInt(bodyCrcIdx, crc32(bodyBytes));

                // Header CRC 계산 후 채우기 (첫 20바이트: magic + bodyLen + bodyOffset + bodyCRC)
                byte[] headerBytes = new byte[20];
                buf.getBytes(headerStart, headerBytes);
                buf.setInt(headerCrcIdx, crc32(headerBytes));

                recordOffset += RECORD_HEADER_SIZE + srbEncodedSize;
            }

            byte[] result = new byte[buf.readableBytes()];
            buf.getBytes(0, result);
            return result;
        } finally {
            buf.release();
        }
    }

    private static int crc32(byte[] data) {
        CRC32 crc = new CRC32();
        crc.update(data);
        return (int) crc.getValue();
    }
}

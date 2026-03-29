package com.gnu.bangbang.s3stream;

import com.gnu.bangbang.ir.RawRecordBatch;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * RecordBatch 리스트를 AutoMQ compacted object 포맷으로 빌드한다.
 *
 * Compacted object layout:
 *   [DataBlock(s)]
 *   [IndexBlock: DataBlockIndex × N, each 36 bytes]
 *   [Footer: 48 bytes]
 *
 * Footer (last 48 bytes from end):
 *   dataBlockSize(8) + indexBlockSize(4) + reserved(28) + magic(8)
 *   magic = 0x88E241B785F4CFF7
 */
public class CompactedObjectBuilder {

    private static final byte DATA_BLOCK_MAGIC = 0x5A;
    private static final byte DATA_BLOCK_FLAG = 0x00;
    private static final byte STREAM_RECORD_MAGIC = 0x22;
    private static final long FOOTER_MAGIC = 0x88E241B785F4CFF7L;
    private static final int FOOTER_SIZE = 48;
    private static final int DATA_BLOCK_INDEX_SIZE = 36;

    /**
     * 단일 stream의 RecordBatch들을 compacted object bytes로 빌드.
     */
    public byte[] build(long streamId, long epoch, List<RawRecordBatch> batches) {
        if (batches.isEmpty()) return new byte[0];

        // 1. DataBlock
        ByteBuf dataBlock = Unpooled.buffer();
        dataBlock.writeByte(DATA_BLOCK_MAGIC);
        dataBlock.writeByte(DATA_BLOCK_FLAG);

        long startOffset = batches.get(0).baseOffset();
        long endOffset = batches.get(batches.size() - 1).lastOffset() + 1;
        int recordCount = 0;

        for (RawRecordBatch batch : batches) {
            ByteBuffer payload = batch.rawBuffer();
            int payloadSize = payload.remaining();
            int count = (int) (batch.lastOffset() - batch.baseOffset() + 1);

            dataBlock.writeByte(STREAM_RECORD_MAGIC);
            dataBlock.writeLong(streamId);
            dataBlock.writeLong(epoch);
            dataBlock.writeLong(batch.baseOffset());
            dataBlock.writeInt(count);
            dataBlock.writeInt(payloadSize);
            dataBlock.writeBytes(payload);

            recordCount += count;
        }

        int dataBlockSize = dataBlock.readableBytes();

        // 2. IndexBlock (36 bytes per DataBlockIndex)
        ByteBuf indexBlock = Unpooled.buffer(DATA_BLOCK_INDEX_SIZE);
        indexBlock.writeLong(streamId);
        indexBlock.writeLong(startOffset);
        indexBlock.writeInt((int) (endOffset - startOffset));
        indexBlock.writeInt(recordCount);
        indexBlock.writeLong(0);              // startPosition = 0
        indexBlock.writeInt(dataBlockSize);

        int indexBlockSize = indexBlock.readableBytes();

        // 3. Footer (48 bytes)
        ByteBuf footer = Unpooled.buffer(FOOTER_SIZE);
        footer.writeLong(dataBlockSize);     // dataBlockSize
        footer.writeInt(indexBlockSize);      // indexBlockSize
        footer.writeZero(28);                // reserved
        footer.writeLong(FOOTER_MAGIC);      // magic

        // 4. 조합
        int totalSize = dataBlockSize + indexBlockSize + FOOTER_SIZE;
        byte[] result = new byte[totalSize];
        dataBlock.getBytes(0, result, 0, dataBlockSize);
        indexBlock.getBytes(0, result, dataBlockSize, indexBlockSize);
        footer.getBytes(0, result, dataBlockSize + indexBlockSize, FOOTER_SIZE);

        dataBlock.release();
        indexBlock.release();
        footer.release();

        return result;
    }
}

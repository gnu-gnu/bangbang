package com.gnu.bangbang.s3stream;

import com.automq.stream.s3.DataBlockIndex;
import com.automq.stream.s3.ObjectReader;
import com.automq.stream.s3.metadata.S3ObjectMetadata;
import com.automq.stream.s3.metadata.S3ObjectType;
import com.automq.stream.s3.model.StreamRecordBatch;
import com.gnu.bangbang.ir.RawRecordBatch;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * AutoMQ의 compacted S3 오브젝트 (StreamSetObject, StreamObject)를 파싱하여
 * streamId별 RawRecordBatch 리스트로 변환한다.
 *
 * Compacted object format:
 *   [DataBlock 0] [DataBlock 1] ... [IndexBlock] [Footer]
 *
 * BasicObjectInfo.parse()로 IndexBlock을 파싱하여 DataBlock 위치를 알아내고,
 * 각 DataBlock을 DataBlockGroup으로 읽어 StreamRecordBatch를 추출한다.
 */
public class CompactedObjectParser {

    private static final Logger log = LoggerFactory.getLogger(CompactedObjectParser.class);

    /**
     * Compacted object의 raw bytes를 파싱하여 streamId → RecordBatch 리스트 맵으로 반환.
     *
     * @param objectBytes raw object bytes
     * @param objectId    KRaft에서 가져온 object ID (S3ObjectMetadata 생성에 필요)
     */
    public Map<Long, List<RawRecordBatch>> parse(byte[] objectBytes, long objectId) {
        Map<Long, List<RawRecordBatch>> result = new HashMap<>();
        ByteBuf buf = Unpooled.wrappedBuffer(objectBytes);

        try {
            S3ObjectMetadata metadata = new S3ObjectMetadata(objectId, objectBytes.length,
                    S3ObjectType.STREAM_SET);

            ByteBuf infoSlice = buf.retainedSlice();
            try {
                ObjectReader.BasicObjectInfo info = ObjectReader.BasicObjectInfo.parse(infoSlice, metadata);
                ObjectReader.IndexBlock indexBlock = info.indexBlock();

                for (DataBlockIndex idx : indexBlock.indexes()) {
                    long startPos = idx.startPosition();
                    int size = idx.size();

                    if (startPos + size > objectBytes.length) {
                        log.debug("DataBlock exceeds object boundary, skipping");
                        continue;
                    }

                    ByteBuf dataBlockBuf = buf.retainedSlice((int) startPos, size);
                    try {
                        ObjectReader.DataBlockGroup group = new ObjectReader.DataBlockGroup(dataBlockBuf);
                        for (StreamRecordBatch srb : group.records()) {
                            RawRecordBatch batch = extractKafkaBatch(srb);
                            if (batch != null) {
                                result.computeIfAbsent(srb.getStreamId(), k -> new ArrayList<>()).add(batch);
                            }
                            srb.release();
                        }
                        group.close();
                    } catch (Exception e) {
                        log.debug("Failed to parse data block at pos {}: {}", startPos, e.getMessage());
                    } finally {
                        dataBlockBuf.release();
                    }
                }
            } finally {
                infoSlice.release();
            }
        } catch (Exception e) {
            log.debug("Compacted object parse error (objectId={}): {}", objectId, e.getMessage());
        } finally {
            buf.release();
        }

        return result;
    }

    private RawRecordBatch extractKafkaBatch(StreamRecordBatch srb) {
        ByteBuf payload = srb.getPayload();
        if (payload.readableBytes() < 57) return null;

        byte magic = payload.getByte(payload.readerIndex() + 16);
        if (magic != 2) return null;

        byte[] payloadBytes = new byte[payload.readableBytes()];
        payload.getBytes(payload.readerIndex(), payloadBytes);
        ByteBuffer payloadBuffer = ByteBuffer.wrap(payloadBytes);

        long baseOffset = payloadBuffer.getLong(0);
        int lastOffsetDelta = payloadBuffer.getInt(23);
        long maxTimestamp = payloadBuffer.getLong(35);

        return new RawRecordBatch(
                baseOffset,
                baseOffset + lastOffsetDelta,
                payloadBytes.length,
                ByteBuffer.wrap(payloadBytes),
                maxTimestamp,
                magic
        );
    }
}

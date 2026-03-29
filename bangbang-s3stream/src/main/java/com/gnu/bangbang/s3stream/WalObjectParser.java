package com.gnu.bangbang.s3stream;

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
 * AutoMQ WAL 오브젝트를 파싱하여 streamId별 RawRecordBatch 리스트로 변환한다.
 *
 * WAL 오브젝트 포맷:
 *   [WALObjectHeader (V0=40bytes, V1=48bytes)]
 *   [Record0: RecordHeader(24bytes) + RecordBody]
 *   [Record1: RecordHeader(24bytes) + RecordBody]
 *   ...
 *
 * RecordBody에는 두 종류:
 *   1. StreamRecordBatch encoded: magic(1)=0x22 + streamId(8) + epoch(8) + baseOffset(8) + count(4) + payloadLen(4) + payload
 *   2. Metadata: 일반 WAL 메타데이터 (JSON 등)
 *
 * StreamRecordBatch의 payload가 Kafka RecordBatch raw bytes.
 */
public class WalObjectParser {

    private static final Logger log = LoggerFactory.getLogger(WalObjectParser.class);

    // WAL header magic codes
    private static final int WAL_MAGIC_V0 = 0xEDCBA987;
    private static final int WAL_HEADER_SIZE_V0 = 40;
    // Record header
    private static final int RECORD_HEADER_SIZE = 24;
    private static final int RECORD_MAGIC_DATA = 0x87654321;

    // StreamRecordBatch magic
    private static final byte STREAM_RECORD_MAGIC = 0x22;

    /**
     * WAL 오브젝트의 raw bytes를 파싱하여 streamId → RecordBatch 리스트 맵으로 반환한다.
     */
    public Map<Long, List<RawRecordBatch>> parse(byte[] objectBytes) {
        Map<Long, List<RawRecordBatch>> result = new HashMap<>();
        ByteBuf buf = Unpooled.wrappedBuffer(objectBytes);

        try {
            // 1. WAL header 파싱
            if (buf.readableBytes() < 4) return result;
            int magic = buf.getInt(0);
            if (magic != WAL_MAGIC_V0) {
                log.debug("Unknown WAL magic: 0x{}", Integer.toHexString(magic));
                return result;
            }

            // V0/V1 구분: 0x28에 RecordHeader magic(0x87654321)이 있으면 V0(40), 아니면 V1(48)
            int headerSize;
            if (buf.readableBytes() >= 48 && buf.getInt(WAL_HEADER_SIZE_V0) != RECORD_MAGIC_DATA) {
                headerSize = 48; // V1: trimOffset 필드 추가
            } else {
                headerSize = WAL_HEADER_SIZE_V0;
            }

            if (buf.readableBytes() < headerSize) return result;

            // stickyRecordLength: offset 20
            long stickyRecordLength = buf.getLong(20);
            if (stickyRecordLength < 0 || stickyRecordLength > buf.readableBytes()) return result;

            int pos = headerSize + (int) stickyRecordLength;

            // 2. Record들을 순차 파싱
            while (pos + RECORD_HEADER_SIZE <= buf.readableBytes()) {
                int recordMagic = buf.getInt(pos);
                if (recordMagic != RECORD_MAGIC_DATA) {
                    break; // 더 이상 유효한 레코드 없음
                }

                int bodyLength = buf.getInt(pos + 4);
                if (bodyLength <= 0) break;
                // pos+8: bodyOffset(8), pos+16: bodyCRC(4), pos+20: headerCRC(4)

                int bodyStart = pos + RECORD_HEADER_SIZE;
                if (bodyStart + bodyLength > buf.readableBytes()) {
                    log.debug("Record body exceeds object boundary at pos={}", pos);
                    break;
                }

                // 3. Record body 파싱
                parseRecordBody(buf, bodyStart, bodyLength, result);

                pos = bodyStart + bodyLength;
            }
        } catch (Exception e) {
            log.debug("WAL parse error: {}", e.getMessage());
        } finally {
            buf.release();
        }

        return result;
    }

    /**
     * Record body를 파싱한다. StreamRecordBatch encoded 포맷이면 추출한다.
     */
    private void parseRecordBody(ByteBuf buf, int offset, int length, Map<Long, List<RawRecordBatch>> result) {
        if (length < 1) return;

        byte bodyMagic = buf.getByte(offset);

        if (bodyMagic == STREAM_RECORD_MAGIC) {
            // StreamRecordBatch encoded format:
            // magic(1) + streamId(8) + epoch(8) + baseOffset(8) + count(4) + payloadLen(4) + payload
            int minSize = 1 + 8 + 8 + 8 + 4 + 4; // 33 bytes header
            if (length < minSize) return;

            long streamId = buf.getLong(offset + 1);
            // offset+9: epoch(8), offset+17: baseOffset(8), offset+25: count(4)
            int payloadLen = buf.getInt(offset + 29);

            int payloadStart = offset + 33;
            if (payloadStart + payloadLen > offset + length) {
                log.debug("StreamRecordBatch payload exceeds record boundary");
                return;
            }

            if (payloadLen < 57) {
                return; // Kafka RecordBatch v2 최소 크기보다 작으면 메타데이터 레코드
            }

            // Kafka RecordBatch v2 검증: offset 16에 magic byte = 2
            byte magic = buf.getByte(payloadStart + 16);
            if (magic != 2) {
                log.debug("Not a Kafka RecordBatch (magic={}) for stream {}, skipping", magic, streamId);
                return;
            }

            byte[] payloadBytes = new byte[payloadLen];
            buf.getBytes(payloadStart, payloadBytes);
            ByteBuffer payloadBuffer = ByteBuffer.wrap(payloadBytes);

            // Kafka RecordBatch v2 layout:
            // 0:baseOffset(8) 8:batchLength(4) 12:partitionLeaderEpoch(4) 16:magic(1)
            // 17:crc(4) 21:attributes(2) 23:lastOffsetDelta(4) 27:firstTimestamp(8) 35:maxTimestamp(8)
            long batchBaseOffset = payloadBuffer.getLong(0);
            int lastOffsetDelta = payloadBuffer.getInt(23);
            long maxTimestamp = payloadBuffer.getLong(35);

            RawRecordBatch batch = new RawRecordBatch(
                    batchBaseOffset,
                    batchBaseOffset + lastOffsetDelta,
                    payloadLen,
                    ByteBuffer.wrap(payloadBytes),
                    maxTimestamp,
                    magic
            );

            result.computeIfAbsent(streamId, k -> new ArrayList<>()).add(batch);
        }
        // 그 외 (metadata 레코드)는 무시
    }
}

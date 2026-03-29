package com.gnu.bangbang.kafka;

import com.gnu.bangbang.ir.AbortedTxn;
import com.gnu.bangbang.ir.IndexEntry;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.ir.SegmentData;
import com.gnu.bangbang.ir.TimeIndexEntry;
import org.apache.kafka.common.record.FileRecords;
import org.apache.kafka.common.record.RecordBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * 단일 Kafka log segment 파일 그룹(.log, .index, .timeindex, .txnindex)을 파싱하여
 * SegmentData IR로 변환한다.
 */
public class SegmentFileReader {

    private static final Logger log = LoggerFactory.getLogger(SegmentFileReader.class);
    private static final long MAX_SEGMENT_FILE_SIZE = 1L * 1024 * 1024 * 1024; // 1GB

    public SegmentData readSegment(long baseOffset, Path logFile, Path indexFile,
                                   Path timeIndexFile, Path txnIndexFile) throws IOException {
        List<RawRecordBatch> records = readLogFile(logFile);
        List<IndexEntry> indexEntries = readIndexFile(indexFile);
        List<TimeIndexEntry> timeIndexEntries = readTimeIndexFile(timeIndexFile);
        List<AbortedTxn> abortedTxns = (txnIndexFile != null && txnIndexFile.toFile().exists())
                ? readTxnIndexFile(txnIndexFile) : List.of();
        long byteSize = logFile.toFile().length();

        log.debug("Segment baseOffset={}: {} batches, {} index entries, {} bytes",
                baseOffset, records.size(), indexEntries.size(), byteSize);

        return new SegmentData(baseOffset, records, indexEntries, timeIndexEntries, abortedTxns, byteSize);
    }

    /**
     * .log 파일을 파싱하여 RecordBatch raw bytes를 추출한다.
     * 파일을 한 번만 읽고, FileRecords로 batch boundary를 파싱한 뒤 raw bytes를 슬라이스한다.
     */
    List<RawRecordBatch> readLogFile(Path logFile) throws IOException {
        List<RawRecordBatch> batches = new ArrayList<>();

        ByteBuffer wholeFile;
        try (FileChannel channel = FileChannel.open(logFile, StandardOpenOption.READ)) {
            long fileSize = channel.size();
            if (fileSize > MAX_SEGMENT_FILE_SIZE) {
                throw new IOException("Segment file too large: " + fileSize + " bytes (max " + MAX_SEGMENT_FILE_SIZE + ")");
            }
            wholeFile = ByteBuffer.allocate((int) fileSize);
            channel.read(wholeFile);
            wholeFile.flip();
        }

        // FileRecords를 wholeFile의 MemoryRecords 대신 파일에서 열어 batch metadata만 파싱
        try (FileRecords fileRecords = FileRecords.open(logFile.toFile(), false)) {
            int position = 0;
            for (RecordBatch batch : fileRecords.batches()) {
                int size = batch.sizeInBytes();
                ByteBuffer slice = wholeFile.slice(position, size);
                position += size;

                batches.add(new RawRecordBatch(
                        batch.baseOffset(),
                        batch.lastOffset(),
                        size,
                        slice,
                        batch.maxTimestamp(),
                        batch.magic()
                ));
            }
        }

        return batches;
    }

    /**
     * .index 파일 파싱: 8-byte entries (4-byte relative offset + 4-byte position).
     */
    List<IndexEntry> readIndexFile(Path indexFile) throws IOException {
        List<IndexEntry> entries = new ArrayList<>();

        try (FileChannel channel = FileChannel.open(indexFile, StandardOpenOption.READ)) {
            if (channel.size() > MAX_SEGMENT_FILE_SIZE) {
                throw new IOException("Index file too large: " + channel.size());
            }
            ByteBuffer buffer = ByteBuffer.allocate((int) channel.size());
            channel.read(buffer);
            buffer.flip();

            while (buffer.remaining() >= 8) {
                int relativeOffset = buffer.getInt();
                int position = buffer.getInt();
                if (relativeOffset == 0 && position == 0) {
                    break; // pre-allocated padding 또는 빈 index
                }
                entries.add(new IndexEntry(relativeOffset, position));
            }
        }

        return entries;
    }

    /**
     * .timeindex 파일 파싱: 12-byte entries (8-byte timestamp + 4-byte relative offset).
     */
    List<TimeIndexEntry> readTimeIndexFile(Path timeIndexFile) throws IOException {
        List<TimeIndexEntry> entries = new ArrayList<>();

        try (FileChannel channel = FileChannel.open(timeIndexFile, StandardOpenOption.READ)) {
            if (channel.size() > MAX_SEGMENT_FILE_SIZE) {
                throw new IOException("TimeIndex file too large: " + channel.size());
            }
            ByteBuffer buffer = ByteBuffer.allocate((int) channel.size());
            channel.read(buffer);
            buffer.flip();

            while (buffer.remaining() >= 12) {
                long timestamp = buffer.getLong();
                int relativeOffset = buffer.getInt();
                if (timestamp == -1 || (timestamp == 0 && relativeOffset == 0 && !entries.isEmpty())) {
                    break; // padding
                }
                entries.add(new TimeIndexEntry(timestamp, relativeOffset));
            }
        }

        return entries;
    }

    /**
     * .txnindex 파일 파싱: aborted transaction entries.
     */
    List<AbortedTxn> readTxnIndexFile(Path txnIndexFile) throws IOException {
        List<AbortedTxn> txns = new ArrayList<>();

        try (FileChannel channel = FileChannel.open(txnIndexFile, StandardOpenOption.READ)) {
            if (channel.size() > MAX_SEGMENT_FILE_SIZE) {
                throw new IOException("TxnIndex file too large: " + channel.size());
            }
            ByteBuffer buffer = ByteBuffer.allocate((int) channel.size());
            channel.read(buffer);
            buffer.flip();

            // AbortedTxn: version(2) + producerId(8) + firstOffset(8) + lastOffset(8) + lastStableOffset(8) = 34 bytes
            // 또는 version 없이 32 bytes (producerId + firstOffset + lastOffset + lastStableOffset)
            while (buffer.remaining() >= 32) {
                long producerId = buffer.getLong();
                long firstOffset = buffer.getLong();
                long lastOffset = buffer.getLong();
                long lastStableOffset = buffer.getLong();
                txns.add(new AbortedTxn(producerId, firstOffset, lastOffset, lastStableOffset));
            }
        }

        return txns;
    }
}

package com.gnu.bangbang.kafka;

import com.gnu.bangbang.ir.AbortedTxn;
import com.gnu.bangbang.ir.IndexEntry;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.ir.SegmentData;
import com.gnu.bangbang.ir.TimeIndexEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * SegmentData IR을 Kafka log segment 파일 그룹(.log, .index, .timeindex, .txnindex)으로 기록한다.
 */
public class SegmentFileWriter {

    private static final Logger log = LoggerFactory.getLogger(SegmentFileWriter.class);

    /**
     * SegmentData를 지정된 디렉토리에 파일로 기록한다.
     * 파일명은 baseOffset을 20자리 zero-pad한 형식.
     */
    public void writeSegment(SegmentData segment, Path outputDir) throws IOException {
        String baseName = String.format("%020d", segment.baseOffset());
        Path logFile = outputDir.resolve(baseName + ".log");
        Path indexFile = outputDir.resolve(baseName + ".index");
        Path timeIndexFile = outputDir.resolve(baseName + ".timeindex");

        writeLogFile(segment, logFile);
        writeIndexFile(segment, indexFile);
        writeTimeIndexFile(segment, timeIndexFile);

        if (!segment.abortedTxns().isEmpty()) {
            Path txnIndexFile = outputDir.resolve(baseName + ".txnindex");
            writeTxnIndexFile(segment, txnIndexFile);
        }

        log.debug("Wrote segment baseOffset={} to {}", segment.baseOffset(), outputDir);
    }

    /**
     * .log 파일: RecordBatch raw bytes를 순차 기록.
     */
    private void writeLogFile(SegmentData segment, Path logFile) throws IOException {
        try (FileChannel channel = FileChannel.open(logFile,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            for (RawRecordBatch batch : segment.records()) {
                ByteBuffer buf = batch.rawBuffer();
                while (buf.hasRemaining()) {
                    channel.write(buf);
                }
            }
        }
    }

    /**
     * .index 파일: 8-byte entries (4-byte relative offset + 4-byte position).
     */
    private void writeIndexFile(SegmentData segment, Path indexFile) throws IOException {
        try (FileChannel channel = FileChannel.open(indexFile,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer entry = ByteBuffer.allocate(8);
            for (IndexEntry ie : segment.indexEntries()) {
                entry.clear();
                entry.putInt(ie.relativeOffset());
                entry.putInt(ie.position());
                entry.flip();
                channel.write(entry);
            }
        }
    }

    /**
     * .timeindex 파일: 12-byte entries (8-byte timestamp + 4-byte relative offset).
     */
    private void writeTimeIndexFile(SegmentData segment, Path timeIndexFile) throws IOException {
        try (FileChannel channel = FileChannel.open(timeIndexFile,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer entry = ByteBuffer.allocate(12);
            for (TimeIndexEntry tie : segment.timeIndexEntries()) {
                entry.clear();
                entry.putLong(tie.timestamp());
                entry.putInt(tie.relativeOffset());
                entry.flip();
                channel.write(entry);
            }
        }
    }

    /**
     * .txnindex 파일: 32-byte entries.
     */
    private void writeTxnIndexFile(SegmentData segment, Path txnIndexFile) throws IOException {
        try (FileChannel channel = FileChannel.open(txnIndexFile,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer entry = ByteBuffer.allocate(32);
            for (AbortedTxn txn : segment.abortedTxns()) {
                entry.clear();
                entry.putLong(txn.producerId());
                entry.putLong(txn.firstOffset());
                entry.putLong(txn.lastOffset());
                entry.putLong(txn.lastStableOffset());
                entry.flip();
                channel.write(entry);
            }
        }
    }
}

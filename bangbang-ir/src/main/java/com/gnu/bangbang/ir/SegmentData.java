package com.gnu.bangbang.ir;

import java.util.List;

/**
 * 단일 Kafka log segment의 중간 표현.
 */
public final class SegmentData {

    private final long baseOffset;
    private final List<RawRecordBatch> records;
    private final List<IndexEntry> indexEntries;
    private final List<TimeIndexEntry> timeIndexEntries;
    private final List<AbortedTxn> abortedTxns;
    private final long byteSize;

    public SegmentData(long baseOffset, List<RawRecordBatch> records,
                       List<IndexEntry> indexEntries, List<TimeIndexEntry> timeIndexEntries,
                       List<AbortedTxn> abortedTxns, long byteSize) {
        this.baseOffset = baseOffset;
        this.records = List.copyOf(records);
        this.indexEntries = List.copyOf(indexEntries);
        this.timeIndexEntries = List.copyOf(timeIndexEntries);
        this.abortedTxns = List.copyOf(abortedTxns);
        this.byteSize = byteSize;
    }

    public long baseOffset() {
        return baseOffset;
    }

    public List<RawRecordBatch> records() {
        return records;
    }

    public List<IndexEntry> indexEntries() {
        return indexEntries;
    }

    public List<TimeIndexEntry> timeIndexEntries() {
        return timeIndexEntries;
    }

    public List<AbortedTxn> abortedTxns() {
        return abortedTxns;
    }

    public long byteSize() {
        return byteSize;
    }

    @Override
    public String toString() {
        return "SegmentData{baseOffset=" + baseOffset +
                ", records=" + records.size() +
                ", byteSize=" + byteSize + "}";
    }
}

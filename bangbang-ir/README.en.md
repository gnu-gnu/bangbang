[한국어](README.md)

# bangbang-ir

Module that defines the **Intermediate Representation (IR)** between Kafka and AutoMQ S3Stream.

## Role

Both formats use Kafka `RecordBatch` as the atomic unit.
This module provides immutable data classes that preserve RecordBatch raw bytes while holding metadata (offset, index, leader epoch, etc.).

## Core Classes

```
PartitionData
├── topic, partition
├── segments: List<SegmentData>
├── leaderEpochs: List<LeaderEpochEntry>
└── producerStates: Map<Long, ProducerState>

SegmentData
├── baseOffset
├── records: List<RawRecordBatch>    ← RecordBatch raw bytes
├── indexEntries: List<IndexEntry>
├── timeIndexEntries: List<TimeIndexEntry>
├── abortedTxns: List<AbortedTxn>
└── byteSize

RawRecordBatch
├── baseOffset, lastOffset
├── sizeInBytes
├── rawBuffer: ByteBuffer (read-only)  ← original bytes as-is
├── maxTimestamp
└── magic
```

## Design Principles

- All classes are **immutable**
- `RawRecordBatch.rawBuffer` is protected with `asReadOnlyBuffer()`
- Defensive copies via `List.copyOf()`, `Map.copyOf()`
- RecordBatch internals are never parsed or transformed (zero-copy principle)

## Dependencies

None. Uses only pure Java classes.

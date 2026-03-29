[한국어](README.md)

# bangbang-kafka

Module for reading and writing Kafka log segment files.

## Role

Parses `.log`, `.index`, `.timeindex`, `.txnindex`, and `leader-epoch-checkpoint` files from the Kafka data directory into IR (`PartitionData`), and writes IR back to Kafka log segment files.

## Core Classes

| Class | Role |
|-------|------|
| `KafkaLogReader` | Scans data directory → Returns list of `PartitionData` |
| `KafkaLogWriter` | `PartitionData` → Directory/file creation |
| `SegmentFileReader` | Parses a single segment file group (.log, .index, etc.) |
| `SegmentFileWriter` | Creates a single segment file group |
| `CheckpointReader` | Parses `leader-epoch-checkpoint` text |
| `CheckpointWriter` | Generates `leader-epoch-checkpoint` text |

## Parsing Approach

- `.log`: Parse batch boundaries with `FileRecords.batches()` + extract raw bytes with `ByteBuffer.slice()`
- `.index`: Fixed 8-byte entries (relativeOffset 4 + position 4)
- `.timeindex`: Fixed 12-byte entries (timestamp 8 + relativeOffset 4)
- `.txnindex`: Fixed 32-byte entries

## Roundtrip Guarantee

`Kafka Log → IR → Kafka Log` conversion is verified to be byte-for-byte lossless by tests.
RecordBatch CRC, compression, and producer metadata are all preserved exactly as in the original.

## Dependencies

- `bangbang-ir`
- `com.automq:kafka-clients` (AutoMQ-compatible Kafka client, used for `FileRecords`, etc.)

[한국어](../format-guide.md)

# Kafka ↔ AutoMQ S3Stream Format Conversion Detailed Guide

This document explains the binary formats of Kafka log segments and AutoMQ S3Stream at the byte level,
and describes how the BangBang converter transitions between the two formats.

## Core Principle

Both formats use Kafka `RecordBatch` as the atomic data unit.

```
Kafka .log file:    [RecordBatch][RecordBatch][RecordBatch]...
AutoMQ S3 object:   [Wrapper][RecordBatch][Wrapper][RecordBatch]...
```

The converter **never touches** the raw bytes of a RecordBatch.
The only conversion target is the envelope (indexing, metadata, object layout).

---

## 1. Kafka Log Segment Format

Each topic-partition is stored in an independent directory, with files split by segment.

### 1.1 Directory Structure

```
<kafka-data-dir>/
└── <topic>-<partition>/
    ├── 00000000000000000000.log            # First segment (baseOffset=0)
    ├── 00000000000000000000.index
    ├── 00000000000000000000.timeindex
    ├── 00000000000000000000.txnindex       # Only when transactions are present
    ├── 00000000000050000000.log            # Second segment (baseOffset=50000000)
    ├── 00000000000050000000.index
    ├── 00000000000050000000.timeindex
    ├── leader-epoch-checkpoint
    └── partition.metadata
```

Filenames are the `baseOffset` zero-padded to 20 digits.

### 1.2 .log File — RecordBatch Container

RecordBatches are laid out consecutively with no header.

```
┌─────────────────┐
│  RecordBatch 0  │  offset 0..0
├─────────────────┤
│  RecordBatch 1  │  offset 1..10
├─────────────────┤
│  RecordBatch 2  │  offset 11..20
├─────────────────┤
│       ...       │
└─────────────────┘
```

### 1.3 RecordBatch Binary Format (v2)

The standard format for current Kafka (3.x). All messages are stored in this structure.

```
Offset  Size  Field                  Description
──────  ────  ─────                  ───────────
0       8     baseOffset             First offset of this batch
8       4     batchLength            Data size after byte 12
12      4     partitionLeaderEpoch   Leader epoch
16      1     magic                  Format version (v2 = 2)
17      4     crc                    CRC32C (bytes 21~end)
21      2     attributes             Compression, timestamp type, txn, etc.
23      4     lastOffsetDelta        Relative offset of the last record
27      8     firstTimestamp         First timestamp
35      8     maxTimestamp           Maximum timestamp
43      8     producerId             Idempotent producer ID (-1 if unused)
51      2     producerEpoch          Producer epoch
53      4     baseSequence           First sequence number
57      4     recordCount            Number of records in this batch
61      var   records                Individual records (may be compressed)
```

**Key points for conversion:**
- offset 0: `baseOffset` → IR's `RawRecordBatch.baseOffset`
- offset 16: `magic` → IR's `RawRecordBatch.magic` (must be 2 for a valid v2 batch)
- offset 23: `lastOffsetDelta` → `lastOffset = baseOffset + lastOffsetDelta`
- offset 35: `maxTimestamp` → IR's `RawRecordBatch.maxTimestamp`
- entire bytes → IR's `RawRecordBatch.rawBuffer` (preserved as-is)

### 1.4 .index File — Offset → Position Mapping

Fixed 8-byte entries. Kafka adds an entry every `log.index.interval.bytes` (default 4096).

```
Offset  Size  Field            Description
──────  ────  ─────            ───────────
0       4     relativeOffset   offset - baseOffset (relative to segment)
4       4     position         Byte position within the .log file
```

**Notes:**
- Kafka pre-allocates the file (default 10MB) and fills remaining space with zeros
- When a `(0, 0)` entry appears, everything after is padding — stop parsing

### 1.5 .timeindex File — Timestamp → Offset Mapping

Fixed 12-byte entries.

```
Offset  Size  Field            Description
──────  ────  ─────            ───────────
0       8     timestamp        Millisecond timestamp
8       4     relativeOffset   offset - baseOffset
```

**Notes:**
- `timestamp == -1` indicates the start of padding
- Pre-allocated file size is 4 bytes smaller than `.index` (LCM difference between 12 and 8)

### 1.6 .txnindex File — Aborted Transactions

Fixed 32-byte entries. Only present for partitions that use transactions.

```
Offset  Size  Field            Description
──────  ────  ─────            ───────────
0       8     producerId       Transaction Producer ID
8       8     firstOffset      First offset of the transaction
16      8     lastOffset       Last offset of the transaction
24      8     lastStableOffset LSO at the time of abort
```

### 1.7 leader-epoch-checkpoint — Text File

```
0                    ← version
2                    ← entry count
0 0                  ← epoch=0, startOffset=0
1 1500               ← epoch=1, startOffset=1500
```

---

## 2. AutoMQ S3Stream Format

AutoMQ is a Kafka protocol-compatible broker, but uses S3 for storage.
Data is written to S3 in two stages.

```
Produce request → WAL Object (temporary) → Compaction → StreamSetObject/StreamObject (permanent)
```

### 2.1 S3 Object Types

| Type | Lifetime | Key Pattern | Description |
|------|----------|-------------|-------------|
| WAL Object | Temporary (compacted after 10 min) | `{hash}/{namespace}/{nodeId}/{epoch}/wal/{start}-{end}` | Real-time writes, deleted after compaction |
| StreamSetObject | Permanent | `{objectIdHex}/{namespace}/{objectId}` | Bundled data from multiple streams |
| StreamObject | Permanent | `{objectIdHex}/{namespace}/{objectId}` | Contiguous data from a single stream |

Key examples:
```
# WAL
CFCD208495D565EF66E7DFF9F98764DA/_kafka_ClusterId/0/1774672334869/wal/101-457

# Compacted (objectId=0)
00000000/_kafka_ClusterId/0
```

`{hash}` is `MD5(namespace).toUpperCase()`, where `namespace = "_kafka_" + clusterId`.

### 2.2 WAL Object Binary Format

```
┌──────────────────────────────┐
│  WAL Header (40 or 48 bytes) │
├──────────────────────────────┤
│  Sticky Records (metadata)   │  stickyRecordLength bytes
├──────────────────────────────┤
│  Record 0                    │  RecordHeader(24) + StreamRecordBatch
├──────────────────────────────┤
│  Record 1                    │  RecordHeader(24) + StreamRecordBatch
├──────────────────────────────┤
│       ...                    │
└──────────────────────────────┘
```

#### WAL Header

Both V0 and V1 share the same magic; V1 adds a `trimOffset` field.

```
Offset  Size  Field              V0    V1
──────  ────  ─────              ──    ──
0       4     magic              0xEDCBA987
4       8     startOffset        ✓     ✓     WAL start offset
12      8     recordsLength      ✓     ✓     Total size of the records region
20      8     stickyRecordLength ✓     ✓     Size of sticky (metadata) records
28      4     nodeId             ✓     ✓     Broker node ID
32      8     epoch              ✓     ✓     Leader epoch
40      8     trimOffset         ✗     ✓     Trim position (-1 if unspecified)
```

**V0/V1 detection method:**
```
If 4 bytes at offset 40 == 0x87654321 (RecordHeader magic) → V0 (40 bytes)
Otherwise → V1 (48 bytes)
```

#### Record Header

```
Offset  Size  Field       Description
──────  ────  ─────       ───────────
0       4     magic       0x87654321
4       4     bodyLength  Body size (bytes)
8       8     bodyOffset  Logical offset within the WAL
16      4     bodyCRC     CRC32 of the body
20      4     headerCRC   CRC32 of header[0:20]
```

#### StreamRecordBatch Encoded (Record Body)

AutoMQ's envelope that wraps a RecordBatch.

```
Offset  Size  Field       Description
──────  ────  ─────       ───────────
0       1     magic       0x22 (StreamRecordBatch identifier)
1       8     streamId    AutoMQ stream ID
9       8     epoch       Leader epoch
17      8     baseOffset  Start offset within the stream
25      4     count       Number of records
29      4     payloadLen  Payload size
33      var   payload     ★ Kafka RecordBatch raw bytes ★
```

**Key point: the payload starting at offset 33 is byte-for-byte identical to a Kafka RecordBatch.**

#### WAL Metadata Records

Some WAL objects contain metadata instead of `StreamRecordBatch`.
The body magic is the same `0x22`, but the payload content is JSON.

```
payload structure:
  [flags: 4 bytes] [typeNameLen: 1 byte] [typeName: N bytes] [JSON body]
```

Type varieties:
- `PARTITION` — Basic partition info
- `LOG` — **Contains streamMap** (`"log":1,"tim":2,"txn":-1`)
- `LEADER_EPOCH_CHECKPOINT` — Leader epoch info

**Note:** Metadata WALs are deleted after compaction, so they are not a reliable mapping source.

### 2.3 Compacted Object Binary Format

After compaction, a WAL becomes a StreamSetObject or StreamObject.

```
┌──────────────────┐
│  DataBlock 0     │  Consecutive StreamRecordBatches
├──────────────────┤
│  DataBlock 1     │
├──────────────────┤
│       ...        │
├──────────────────┤
│  DataBlock N     │
├──────────────────┤
│  IndexBlock      │  Position/stream/offset range for each DataBlock
├──────────────────┤
│  Footer          │  IndexBlock position and other metadata
└──────────────────┘
```

#### DataBlock

Each DataBlock starts with magic `0x5A` (90) and contains consecutive StreamRecordBatches inside.
Parsing with `ObjectReader.DataBlockGroup` yields a `StreamRecordBatch` iterator.

#### IndexBlock

Index for each DataBlock. `DataBlockIndex` has the following fields:

```
- streamId:       Which stream the data belongs to
- startOffset:    Start offset
- endOffsetDelta: End offset (relative value)
- recordCount:    Number of records
- startPosition:  Byte position within the object
- size:           DataBlock size
```

#### Parsing Method (using s3stream library)

```java
S3ObjectMetadata metadata = new S3ObjectMetadata(objectId, objectSize, S3ObjectType.STREAM_SET);
BasicObjectInfo info = ObjectReader.BasicObjectInfo.parse(buf, metadata);
IndexBlock indexBlock = info.indexBlock();

for (DataBlockIndex idx : indexBlock.indexes()) {
    ByteBuf dataBlockBuf = buf.retainedSlice(idx.startPosition(), idx.size());
    DataBlockGroup group = new DataBlockGroup(dataBlockBuf);
    for (StreamRecordBatch srb : group.records()) {
        // srb.getPayload() → Kafka RecordBatch raw bytes
    }
}
```

---

## 3. KRaft Metadata — The SSOT for Mapping

AutoMQ extends Kafka's KRaft protocol to store stream metadata in the `__cluster_metadata` topic.

### 3.1 Key Record Types

```json
// Topic name ↔ UUID mapping
{"type":"TOPIC_RECORD","data":{"name":"test-topic","topicId":"JxPXZrSkRPW4KgsRQGlTzg"}}

// Stream ↔ Topic/Partition mapping
// tags: key "0" = topicId (UUID), key "1" = partitionId
{"type":"S3_STREAM_RECORD","data":{
  "streamId":4,
  "streamState":1,
  "tags":[
    {"key":"0","value":"JxPXZrSkRPW4KgsRQGlTzg"},
    {"key":"1","value":"0"}
  ]
}}

// S3 object registration
{"type":"S3_OBJECT_RECORD","data":{"objectId":0,"objectSize":2744173,"objectState":2}}

// StreamSetObject registration
{"type":"S3_STREAM_SET_OBJECT_RECORD","data":{"nodeId":0,"objectId":0,"orderId":0}}
```

### 3.2 Building the Stream → Topic/Partition Mapping

```
TOPIC_RECORD:       topicId → topicName
S3_STREAM_RECORD:   streamId → topicId (tag 0) + partitionId (tag 1)
```

Combining these two records:
```
streamId 4 → topicId "JxPXZrSkRPW4KgsRQGlTzg" → topicName "test-topic", partition 0
```

### 3.3 AutoMQ's Per-Partition Stream Allocation

AutoMQ allocates 3 streams per partition:

```
On partition creation:
  Stream N   → metadata stream (stores ElasticLogMeta)
  Stream N+1 → data stream (stores RecordBatch)     ← this is the actual data
  Stream N+2 → time index stream
```

Only streams with `streamState=1` (OPENED) in `S3_STREAM_RECORD` are active.

### 3.4 Parsing Method

KRaft metadata logs are encoded in Kafka binary protocol, making direct parsing difficult.
The approach parses the JSON output from `kafka-dump-log --cluster-metadata-decoder`.

```bash
docker exec bb-automq /opt/automq/kafka/bin/kafka-dump-log.sh \
  --files /tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log \
  --cluster-metadata-decoder
```

---

## 4. Conversion Pipeline

### 4.1 AutoMQ → Kafka (S3 → Log Segment)

```
                         ┌─ KRaft __cluster_metadata ─┐
                         │  TOPIC_RECORD              │
                         │  S3_STREAM_RECORD          │
                         │  S3_OBJECT_RECORD          │
                         └────────────┬───────────────┘
                                      │
                              streamId → topic/partition mapping
                                      │
    S3 Bucket                         │
    ┌─────────────────┐               │
    │ Compacted Objects│──→ ObjectReader.BasicObjectInfo.parse()
    │ (permanent data) │      → IndexBlock → DataBlockGroup
    ├─────────────────┤      → StreamRecordBatch.getPayload()
    │ WAL Objects     │──→ WalObjectParser.parse()           ──→ RawRecordBatch
    │ (latest data)   │      → RecordHeader → StreamRecordBatch    (raw bytes preserved)
    └─────────────────┘      → payload extraction                   │
                                                                    │
                              ┌─────────────────────────────────────┘
                              │
                              ▼
                      PartitionData (IR)
                      ├── topic: "test-topic"        ← from KRaft mapping
                      ├── partition: 0
                      └── segments:
                          └── SegmentData
                              ├── baseOffset: 0
                              └── records: [RawRecordBatch, ...]
                                                │
                                                ▼
                      KafkaLogWriter
                      ├── .log:       Write RecordBatch raw bytes sequentially
                      ├── .index:     Generate (relativeOffset, position) pairs
                      ├── .timeindex: Generate (timestamp, relativeOffset) pairs
                      ├── .txnindex:  Write AbortedTxn (if present)
                      └── leader-epoch-checkpoint generation
```

### 4.2 Kafka → AutoMQ (Log Segment → S3)

```
    Kafka Data Directory
    ┌─────────────────┐
    │ .log            │──→ FileRecords.batches()
    │ .index          │──→ 8-byte entry parsing
    │ .timeindex      │──→ 12-byte entry parsing
    │ .txnindex       │──→ 32-byte entry parsing
    │ leader-epoch-*  │──→ Text parsing
    └─────────────────┘
              │
              ▼
      PartitionData (IR)
              │
              ▼
      WalObjectBuilder.build()
      ├── WAL Header (48 bytes, V1)
      │   ├── magic: 0xEDCBA987
      │   ├── startOffset, length, stickyRecordLength=0
      │   ├── nodeId, epoch
      │   └── trimOffset: -1
      └── Records (repeated):
          ├── RecordHeader (24 bytes)
          │   ├── magic: 0x87654321
          │   ├── bodyLength, bodyOffset
          │   └── bodyCRC, headerCRC
          └── StreamRecordBatch Encoded (33 + N bytes)
              ├── magic: 0x22
              ├── streamId, epoch, baseOffset, count
              ├── payloadLen: N
              └── payload: RecordBatch raw bytes (N bytes)
              │
              ▼
      S3 Upload → MinIO/S3
```

### 4.3 What Is Preserved vs. Regenerated During Conversion

| Item | Kafka → S3 | S3 → Kafka |
|------|------------|------------|
| RecordBatch raw bytes | **Preserved** (only wrapped as payload) | **Preserved** (extracted from payload) |
| .index entries | Not used (unnecessary for S3) | **Regenerated** (calculated from RecordBatch positions) |
| .timeindex entries | Not used | **Regenerated** (calculated from RecordBatch timestamps) |
| .txnindex | Preserved in IR | **Restored** from IR |
| leader-epoch-checkpoint | Preserved in IR | **Restored** from IR |
| CRC | RecordBatch internal CRC preserved | Maintained as-is (no recalculation needed) |
| Compression (gzip/snappy/lz4/zstd) | Handled within RecordBatch | Maintained as-is (converter does not decompress) |
| streamId | External mapping required | Restored to topic/partition from KRaft |

---

## 5. Byte-Level Conversion Example

### Example: Kafka → WAL → Kafka Conversion of a Single RecordBatch

Original Kafka .log RecordBatch (79 bytes):
```
00: 00 00 00 00 00 00 00 00  baseOffset = 0
08: 00 00 00 47              batchLength = 71
0C: 00 00 00 00              partitionLeaderEpoch = 0
10: 02                       magic = 2
11: xx xx xx xx              crc
15: 00 00                    attributes
17: 00 00 00 00              lastOffsetDelta = 0
1B: 00 00 01 9D 32 B6 D0 15  firstTimestamp
23: 00 00 01 9D 32 B6 D0 15  maxTimestamp
...                          (remaining record data)
```

After conversion to WAL Object:
```
[WAL Header - 48 bytes]
00: ED CB A9 87              magic = 0xEDCBA987
04: 00 00 00 00 00 00 00 00  startOffset = 0
0C: 00 00 00 88              recordsLength = 136 (24 + 33 + 79)
14: 00 00 00 00 00 00 00 00  stickyRecordLength = 0
1C: 00 00 00 00              nodeId = 0
20: 00 00 00 00 00 00 00 00  epoch = 0
28: FF FF FF FF FF FF FF FF  trimOffset = -1

[Record Header - 24 bytes]
30: 87 65 43 21              magic = 0x87654321
34: 00 00 00 70              bodyLength = 112 (33 + 79)
38: 00 00 00 00 00 00 00 00  bodyOffset = 0
40: xx xx xx xx              bodyCRC
44: xx xx xx xx              headerCRC

[StreamRecordBatch - 33 bytes header + 79 bytes payload]
48: 22                       magic = 0x22
49: 00 00 00 00 00 00 00 01  streamId = 1
51: 00 00 00 00 00 00 00 00  epoch = 0
59: 00 00 00 00 00 00 00 00  baseOffset = 0
61: 00 00 00 01              count = 1
65: 00 00 00 4F              payloadLen = 79

[Kafka RecordBatch - 79 bytes, byte-for-byte identical to original]
69: 00 00 00 00 00 00 00 00  ← identical to bytes 0~78 of the original .log
71: 00 00 00 47
75: 00 00 00 00
79: 02
...
```

When converting back to Kafka, extracting 79 bytes starting from offset `0x69` yields a file identical to the original .log.

---

## 6. Data Flow Summary

```
┌─────────────────────────────────────────────────────────────────────┐
│                          SSOT (Single Source of Truth)               │
│                                                                     │
│   KRaft __cluster_metadata                                          │
│   ├── TOPIC_RECORD: topicId ↔ topicName                            │
│   ├── S3_STREAM_RECORD: streamId → topicId + partitionId           │
│   ├── S3_OBJECT_RECORD: objectId, size, state (committed=2)        │
│   └── S3_STREAM_SET_OBJECT_RECORD: nodeId, objectId                │
│                                                                     │
│   With this metadata:                                               │
│   1. We can determine which stream maps to which topic/partition    │
│   2. We can determine which S3 objects contain data                 │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
           ┌───────────────────┴───────────────────┐
           │                                       │
           ▼                                       ▼
┌─────────────────────┐                ┌─────────────────────┐
│   S3 Compacted      │                │   S3 WAL Objects    │
│   Objects           │                │                     │
│                     │                │   (data within the  │
│   (compaction-      │                │    last 10 minutes) │
│    completed        │                │                     │
│    permanent data)  │                │   format:           │
│                     │                │   WAL Header        │
│   format:           │                │   + RecordHeader    │
│   DataBlock[]       │                │   + SRB encoded     │
│   + IndexBlock      │                │     (0x22 + 33B     │
│   + Footer          │                │      + payload)     │
│                     │                │                     │
│   parsing:          │                │   parsing:          │
│   BasicObjectInfo   │                │   Read WAL Header   │
│   .parse() →        │                │   → Iterate records │
│   IndexBlock →      │                │   → Extract SRB     │
│   DataBlockGroup    │                │     payload         │
│   → SRB.payload     │                │                     │
└─────────┬───────────┘                └──────────┬──────────┘
          │                                       │
          │        payload = Kafka RecordBatch     │
          │            (passed through as-is)      │
          └───────────────────┬───────────────────┘
                              │
                              ▼
                    ┌───────────────────┐
                    │   RawRecordBatch  │
                    │   (IR)            │
                    │                   │
                    │   rawBuffer =     │
                    │   Kafka           │
                    │   RecordBatch     │
                    │   raw bytes       │
                    └─────────┬─────────┘
                              │
                              ▼
                    ┌───────────────────┐
                    │   Kafka Log       │
                    │   Segment Files   │
                    │                   │
                    │   .log: rawBuffer  │
                    │    sequential write│
                    │   .index: regen    │
                    │   .timeindex: regen│
                    │   checkpoint:      │
                    │    restored        │
                    └───────────────────┘
```

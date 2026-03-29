# Kafka ↔ AutoMQ S3Stream Bidirectional Converter

[한국어](ARCHITECTURE.md)

## Core Insight
Both formats store Kafka `RecordBatch` as the atomic data unit.
The converter only transforms the **envelope** (indexing, metadata, object layout) — not the message payload.

## Internal Representation (IR)

```
┌─────────────────────────────────────────────────┐
│                  PartitionData                   │
│                                                  │
│  topic: string                                   │
│  partition: int                                  │
│  segments: Vec<SegmentData>                      │
│  leader_epochs: Vec<(epoch, start_offset)>       │
│  producer_states: Map<producer_id, ProducerState>│
│  txn_aborts: Vec<AbortedTxn>                     │
└─────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────┐
│                  SegmentData                     │
│                                                  │
│  base_offset: i64                                │
│  records: Vec<RecordBatch>  ← raw bytes, no transform │
│  index_entries: Vec<(offset, position)>          │
│  time_index_entries: Vec<(timestamp, offset)>    │
│  byte_size: u64                                  │
└─────────────────────────────────────────────────┘
```

## Direction 1: Kafka Log → AutoMQ S3Stream

```
┌──────────────┐    ┌──────────────┐    ┌───────────────────┐    ┌──────────┐
│  Kafka Log   │    │   Kafka      │    │   IR              │    │ S3Stream │
│  Directory   │───▶│   Reader     │───▶│   (PartitionData) │───▶│  Writer  │
│              │    │              │    │                   │    │          │
│ .log         │    │ parse batch  │    │                   │    │ Stream   │
│ .index       │    │ parse index  │    │                   │    │ Set Obj  │
│ .timeindex   │    │ parse epoch  │    │                   │    │ Stream   │
│ .txnindex    │    │ parse snap   │    │                   │    │ Object   │
│ checkpoint   │    │              │    │                   │    │ metadata │
│ snapshot     │    │              │    │                   │    │ → KRaft  │
└──────────────┘    └──────────────┘    └───────────────────┘    └──────────┘
```

### Kafka Reader Details
1. Traverse log directory: `<topic>-<partition>/` pattern matching
2. Parse RecordBatch sequentially from `.log` files
   - Verify magic byte (v0=0, v1=1, v2=2)
   - CRC validation
   - Preserve RecordBatch as raw bytes (no transformation needed)
3. Parse `.index`: 8-byte entries (4-byte relative offset + 4-byte position)
4. Parse `.timeindex`: 12-byte entries (8-byte timestamp + 4-byte relative offset)
5. Parse `.txnindex`: aborted txn entries
6. Parse `leader-epoch-checkpoint`
7. `__consumer_offsets` topic is also a conversion target (preserves consumer group state)

### S3Stream Writer Details
1. PartitionData → Stream mapping
   - Metadata Stream: construct ElasticLogMeta (segment list, segment↔stream mapping)
   - Data Stream: write RecordBatch bytes in Slice units
   - Txn/Time Stream: convert index data
2. Small streams → bundle into Stream Set Object (compaction optimization)
3. Large streams → independent Stream Object
4. Object metadata → register in KRaft
   - S3ObjectMetadata (object id, size, stream ranges)

## Direction 2: AutoMQ S3Stream → Kafka Log

```
┌──────────────┐    ┌──────────────┐    ┌───────────────────┐    ┌──────────┐
│  S3 Bucket   │    │  S3Stream    │    │   IR              │    │  Kafka   │
│              │───▶│  Reader      │───▶│   (PartitionData) │───▶│  Log     │
│ Stream Set   │    │              │    │                   │    │  Writer  │
│ Objects      │    │ parse header │    │                   │    │          │
│ Stream       │    │ demux streams│    │                   │    │ .log     │
│ Objects      │    │ extract meta │    │                   │    │ .index   │
│              │    │ extract data │    │                   │    │ .timeindex│
│ KRaft meta   │    │ parse slices │    │                   │    │ .txnindex│
└──────────────┘    └──────────────┘    └───────────────────┘    └──────────┘
```

### S3Stream Reader Details — The Hard Part
1. Acquire object inventory from KRaft metadata
   - Which objects contain which stream ranges
   - Stream → partition mapping table
2. Parse Stream Set Object
   - Header: list of included streams, each stream's offset range
   - Body: extract data blocks per stream
3. Parse Stream Object
   - Contiguous data for a single stream
4. Restore ElasticLogMeta from Metadata Stream
   - Extract segment list
   - Segment ↔ Stream Slice mapping
5. Extract RecordBatch from Data Stream
   - Separate segments based on Slice boundaries
6. Restore index from Txn/Time stream

### Kafka Log Writer Details
1. Create directory/files per SegmentData
2. `.log`: write RecordBatch raw bytes sequentially
3. `.index`: reconstruct (offset, position) pairs
   - Kafka default: entry every `log.index.interval.bytes` (4096 bytes)
4. `.timeindex`: reconstruct (timestamp, offset) pairs
5. `.txnindex`: write aborted txn records
6. Generate `leader-epoch-checkpoint` file
7. Restore `__consumer_offsets` topic

## Difficulty Analysis

### Easy Parts
- RecordBatch is identical on both sides → zero-copy possible
- Kafka log segment parsing is a well-documented format
- .index / .timeindex have fixed-size entries → mechanical conversion

### Hard Parts

| Challenge | Description | Approach |
|-----------|-------------|----------|
| S3Stream object format | No official spec docs, code is the only source of truth | Reverse engineer `s3stream/` module's Java source |
| KRaft metadata dependency | object↔stream mapping stored in KRaft | Parse KRaft snapshot or build separate metadata export tool |
| Stream Set Object demux | Separate individual streams from composite object | Header parsing logic — refer to `StreamSetObject.java` |
| ElasticLogMeta format | segment↔stream slice mapping structure | Reverse engineer `ElasticLogMeta.java` |
| Compacted objects | Object structure changes after S3Stream internal compaction | Must handle both pre/post compaction |
| Transaction state | Restore producer epoch, sequence number | Full producer snapshot restoration required |

## Tech Stack Proposal

```
Language: Rust (or Go, but Rust for zero-copy + memory safety)

kafka-log/
├── reader.rs      — Kafka log segment parser
├── writer.rs      — Kafka log segment generator
├── batch.rs       — RecordBatch (de)serialization (raw bytes passthrough)
├── index.rs       — .index / .timeindex / .txnindex
└── checkpoint.rs  — leader-epoch, producer-snapshot

s3stream/
├── reader.rs      — S3 object downloader + parser
├── writer.rs      — S3 object builder + uploader
├── stream_set.rs  — Stream Set Object (de)mux
├── stream_obj.rs  — Stream Object (de)serialization
├── meta.rs        — ElasticLogMeta, Slice mapping
└── kraft.rs       — KRaft metadata extraction

core/
├── ir.rs          — PartitionData, SegmentData (intermediate representation)
├── converter.rs   — IR ↔ direction-specific transform
└── pipeline.rs    — parallelized partition processing

cli/
├── main.rs        — CLI (kafka2automq / automq2kafka subcommands)
└── config.rs      — S3 credentials, paths, parallelism settings
```

## Execution Strategy

### Phase 1: Kafka Reader + Writer (roundtrip verification)
- Verify lossless roundtrip: Kafka log → IR → Kafka log
- Compare with kafka-dump-log diff output

### Phase 2: S3Stream format reverse engineering
- Study AutoMQ source (github.com/AutoMQ/automq) s3stream/ module
- Especially: StreamSetObject.java, StreamObject.java, ElasticLogMeta.java
- Hexdump actual S3 objects from test cluster to verify structure

### Phase 3: S3Stream Reader implementation
- Start with single partition, simple cases
- Begin with fresh objects before compaction

### Phase 4: S3Stream Writer implementation
- IR → S3 objects + KRaft metadata

### Phase 5: E2E verification
- Kafka cluster → converter → AutoMQ cluster, produce/consume verification
- AutoMQ cluster → converter → Kafka cluster, produce/consume verification

## Risks

1. **S3Stream format stability**: Object format may change as AutoMQ version upgrades
   → May need version-specific format handlers
2. **KRaft metadata injection**: After conversion, AutoMQ broker needs metadata precisely registered in KRaft to recognize new objects — this is the most fragile part
3. **Consumer offset preservation**: Even if `__consumer_offsets` topic is converted, need to verify that actual offset values map identically on both sides

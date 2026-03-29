# Kafka ↔ AutoMQ S3Stream Bidirectional Converter

[English](ARCHITECTURE.en.md)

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
│  records: Vec<RecordBatch>  ← raw bytes, 무변환  │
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

### Kafka Reader 상세
1. Log directory 순회: `<topic>-<partition>/` 패턴 매칭
2. `.log` 파일에서 RecordBatch 순차 파싱
   - Magic byte 확인 (v0=0, v1=1, v2=2)
   - CRC 검증
   - RecordBatch를 raw bytes로 보존 (변환 불필요)
3. `.index` 파싱: 8-byte entries (4-byte relative offset + 4-byte position)
4. `.timeindex` 파싱: 12-byte entries (8-byte timestamp + 4-byte relative offset)
5. `.txnindex` 파싱: aborted txn entries
6. `leader-epoch-checkpoint` 파싱
7. `__consumer_offsets` topic도 처리 대상 (consumer group state 보존)

### S3Stream Writer 상세
1. PartitionData → Stream 매핑
   - Metadata Stream: ElasticLogMeta 구성 (segment list, segment↔stream mapping)
   - Data Stream: RecordBatch bytes를 Slice 단위로 기록
   - Txn/Time Stream: 인덱스 데이터 변환
2. Small streams → Stream Set Object로 묶기 (compaction 최적화)
3. Large streams → 독립 Stream Object
4. Object metadata → KRaft 등록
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

### S3Stream Reader 상세 — 이게 어려운 부분
1. KRaft metadata에서 object inventory 획득
   - 어떤 object가 어떤 stream range를 포함하는지
   - stream → partition 매핑 테이블
2. Stream Set Object 파싱
   - Header: 포함된 stream 목록, 각 stream의 offset range
   - Body: stream별 data block 추출
3. Stream Object 파싱
   - 단일 stream의 연속 데이터
4. Metadata Stream에서 ElasticLogMeta 복원
   - Segment 목록 추출
   - Segment ↔ Stream Slice 매핑
5. Data Stream에서 RecordBatch 추출
   - Slice 경계 기준으로 segment 분리
6. Txn/Time stream에서 인덱스 복원

### Kafka Log Writer 상세
1. SegmentData별로 디렉토리/파일 생성
2. `.log`: RecordBatch raw bytes 순차 기록
3. `.index`: (offset, position) 쌍으로 재구성
   - Kafka 기본: 매 `log.index.interval.bytes` (4096) 마다 entry
4. `.timeindex`: (timestamp, offset) 쌍으로 재구성
5. `.txnindex`: aborted txn 기록
6. `leader-epoch-checkpoint` 파일 생성
7. `__consumer_offsets` topic 복원

## 핵심 난이도 분석

### 쉬운 부분
- RecordBatch 자체는 양쪽 동일 → zero-copy 가능
- Kafka log segment 파싱은 잘 문서화된 포맷
- .index / .timeindex는 고정 크기 엔트리라 기계적 변환

### 어려운 부분

| 난제 | 설명 | 접근법 |
|------|------|--------|
| S3Stream object format | 공식 spec 문서 없음, 코드가 유일한 진실 | `s3stream/` 모듈의 Java 소스 리버스 엔지니어링 |
| KRaft metadata dependency | object↔stream 매핑이 KRaft에 저장 | KRaft snapshot 파싱 or 별도 metadata export 도구 필요 |
| Stream Set Object demux | composite object에서 개별 stream 분리 | header parsing logic — `StreamSetObject.java` 참조 |
| ElasticLogMeta 포맷 | segment↔stream slice 매핑 구조 | `ElasticLogMeta.java` 역분석 |
| Compacted objects | S3Stream 내부 compaction 후 object 구조 변화 | compaction 전/후 모두 처리해야 함 |
| Transaction state | producer epoch, sequence number 복원 | producer snapshot 완전 복원 필수 |

## 기술 스택 제안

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

## 실행 전략

### Phase 1: Kafka Reader + Writer (roundtrip 검증)
- Kafka log → IR → Kafka log 로 lossless roundtrip 확인
- kafka-dump-log 결과와 diff 비교

### Phase 2: S3Stream format 역분석
- AutoMQ 소스 (github.com/AutoMQ/automq) 의 s3stream/ 모듈 정독
- 특히: StreamSetObject.java, StreamObject.java, ElasticLogMeta.java
- 테스트 클러스터에서 실제 S3 object를 hexdump해서 구조 확인

### Phase 3: S3Stream Reader 구현
- 단일 partition, 단순 케이스부터
- compaction 안 된 fresh object부터 시작

### Phase 4: S3Stream Writer 구현
- IR → S3 objects + KRaft metadata

### Phase 5: E2E 검증
- Kafka cluster → converter → AutoMQ cluster, produce/consume 검증
- AutoMQ cluster → converter → Kafka cluster, produce/consume 검증

## 리스크

1. **S3Stream format stability**: AutoMQ 버전 올라가면 object format 바뀔 수 있음
   → 버전별 format handler 필요할 수도
2. **KRaft metadata 주입**: 변환 후 AutoMQ broker가 새 object를 인식하려면
   KRaft에 메타데이터를 정확히 등록해야 함 — 이게 가장 fragile한 부분
3. **Consumer offset 보존**: `__consumer_offsets` topic을 변환해도
   actual offset 값이 양쪽에서 동일하게 매핑되는지 검증 필요

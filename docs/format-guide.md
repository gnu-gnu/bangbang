# Kafka ↔ AutoMQ S3Stream 포맷 변환 상세 가이드

이 문서는 Kafka log segment와 AutoMQ S3Stream의 바이너리 포맷을 바이트 레벨로 설명하고,
BangBang 변환기가 두 포맷 사이를 어떻게 전환하는지 기술한다.

## 핵심 원칙

양쪽 포맷 모두 Kafka `RecordBatch`를 원자 데이터 단위로 사용한다.

```
Kafka .log 파일:    [RecordBatch][RecordBatch][RecordBatch]...
AutoMQ S3 오브젝트:  [Wrapper][RecordBatch][Wrapper][RecordBatch]...
```

변환기는 RecordBatch의 raw bytes를 **절대 건드리지 않는다**.
변환 대상은 오직 envelope (인덱싱, 메타데이터, 오브젝트 레이아웃)이다.

---

## 1. Kafka Log Segment 포맷

각 topic-partition은 독립 디렉토리에 저장되며, segment 단위로 파일이 분할된다.

### 1.1 디렉토리 구조

```
<kafka-data-dir>/
└── <topic>-<partition>/
    ├── 00000000000000000000.log            # 첫 번째 segment (baseOffset=0)
    ├── 00000000000000000000.index
    ├── 00000000000000000000.timeindex
    ├── 00000000000000000000.txnindex       # 트랜잭션이 있는 경우에만
    ├── 00000000000050000000.log            # 두 번째 segment (baseOffset=50000000)
    ├── 00000000000050000000.index
    ├── 00000000000050000000.timeindex
    ├── leader-epoch-checkpoint
    └── partition.metadata
```

파일명은 `baseOffset`을 20자리 zero-padding한 것이다.

### 1.2 .log 파일 — RecordBatch 컨테이너

헤더 없이 RecordBatch가 연속으로 배치된다.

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

### 1.3 RecordBatch 바이너리 포맷 (v2)

현재 Kafka(3.x)의 표준 포맷. 모든 메시지는 이 구조로 저장된다.

```
Offset  Size  Field                  설명
──────  ────  ─────                  ────
0       8     baseOffset             이 배치의 첫 번째 offset
8       4     batchLength            12바이트 이후의 데이터 크기
12      4     partitionLeaderEpoch   리더 에포크
16      1     magic                  포맷 버전 (v2 = 2)
17      4     crc                    CRC32C (byte 21~끝)
21      2     attributes             압축, 타임스탬프 타입, txn 등
23      4     lastOffsetDelta        마지막 레코드의 상대 offset
27      8     firstTimestamp         첫 번째 타임스탬프
35      8     maxTimestamp           최대 타임스탬프
43      8     producerId             Idempotent producer ID (-1이면 미사용)
51      2     producerEpoch          Producer 에포크
53      4     baseSequence           첫 번째 시퀀스 번호
57      4     recordCount            이 배치 안의 레코드 수
61      var   records                개별 레코드들 (압축될 수 있음)
```

**변환 시 핵심 포인트:**
- offset 0: `baseOffset` → IR의 `RawRecordBatch.baseOffset`
- offset 16: `magic` → IR의 `RawRecordBatch.magic` (반드시 2여야 유효한 v2 배치)
- offset 23: `lastOffsetDelta` → `lastOffset = baseOffset + lastOffsetDelta`
- offset 35: `maxTimestamp` → IR의 `RawRecordBatch.maxTimestamp`
- 전체 바이트 → IR의 `RawRecordBatch.rawBuffer` (그대로 보존)

### 1.4 .index 파일 — Offset → Position 매핑

고정 8바이트 엔트리. Kafka는 `log.index.interval.bytes` (기본 4096) 마다 엔트리를 추가한다.

```
Offset  Size  Field            설명
──────  ────  ─────            ────
0       4     relativeOffset   offset - baseOffset (세그먼트 기준 상대값)
4       4     position         .log 파일 내 바이트 위치
```

**특이사항:**
- Kafka는 파일을 미리 할당 (기본 10MB)하고 남는 영역을 0으로 채운다
- `(0, 0)` 엔트리가 나타나면 이후는 전부 padding이므로 파싱 중단

### 1.5 .timeindex 파일 — Timestamp → Offset 매핑

고정 12바이트 엔트리.

```
Offset  Size  Field            설명
──────  ────  ─────            ────
0       8     timestamp        밀리초 타임스탬프
8       4     relativeOffset   offset - baseOffset
```

**특이사항:**
- `timestamp == -1`이면 padding 시작
- pre-allocated 파일 크기가 `.index`보다 4바이트 작음 (12 vs 8의 LCM 차이)

### 1.6 .txnindex 파일 — 중단된 트랜잭션

고정 32바이트 엔트리. 트랜잭션이 사용된 파티션에만 존재.

```
Offset  Size  Field            설명
──────  ────  ─────            ────
0       8     producerId       트랜잭션 Producer ID
8       8     firstOffset      트랜잭션의 첫 offset
16      8     lastOffset       트랜잭션의 마지막 offset
24      8     lastStableOffset 중단 시점의 LSO
```

### 1.7 leader-epoch-checkpoint — 텍스트 파일

```
0                    ← 버전
2                    ← 엔트리 수
0 0                  ← epoch=0, startOffset=0
1 1500               ← epoch=1, startOffset=1500
```

---

## 2. AutoMQ S3Stream 포맷

AutoMQ는 Kafka 프로토콜 호환 브로커이지만, 저장소는 S3를 사용한다.
데이터는 두 단계로 S3에 기록된다.

```
Produce 요청 → WAL Object (임시) → Compaction → StreamSetObject/StreamObject (영구)
```

### 2.1 S3 오브젝트 종류

| 종류 | 수명 | 키 패턴 | 설명 |
|------|------|---------|------|
| WAL Object | 임시 (10분 후 compaction) | `{hash}/{namespace}/{nodeId}/{epoch}/wal/{start}-{end}` | 실시간 기록, compaction 후 삭제 |
| StreamSetObject | 영구 | `{objectIdHex}/{namespace}/{objectId}` | 여러 stream의 데이터를 묶은 것 |
| StreamObject | 영구 | `{objectIdHex}/{namespace}/{objectId}` | 단일 stream의 연속 데이터 |

키 예시:
```
# WAL
CFCD208495D565EF66E7DFF9F98764DA/_kafka_ClusterId/0/1774672334869/wal/101-457

# Compacted (objectId=0)
00000000/_kafka_ClusterId/0
```

`{hash}`는 `MD5(namespace).toUpperCase()`이며, `namespace = "_kafka_" + clusterId`.

### 2.2 WAL Object 바이너리 포맷

```
┌──────────────────────────────┐
│  WAL Header (40 or 48 bytes) │
├──────────────────────────────┤
│  Sticky Records (메타데이터)  │  stickyRecordLength만큼
├──────────────────────────────┤
│  Record 0                    │  RecordHeader(24) + StreamRecordBatch
├──────────────────────────────┤
│  Record 1                    │  RecordHeader(24) + StreamRecordBatch
├──────────────────────────────┤
│       ...                    │
└──────────────────────────────┘
```

#### WAL Header

V0과 V1 모두 magic은 동일하며, V1에 `trimOffset` 필드가 추가된다.

```
Offset  Size  Field              V0    V1
──────  ────  ─────              ──    ──
0       4     magic              0xEDCBA987
4       8     startOffset        ✓     ✓     WAL 시작 오프셋
12      8     recordsLength      ✓     ✓     레코드 영역 총 크기
20      8     stickyRecordLength ✓     ✓     sticky(메타데이터) 레코드 크기
28      4     nodeId             ✓     ✓     브로커 노드 ID
32      8     epoch              ✓     ✓     리더 에포크
40      8     trimOffset         ✗     ✓     trim 위치 (-1이면 미지정)
```

**V0/V1 판별 방법:**
```
offset 40의 4바이트 == 0x87654321 (RecordHeader magic) → V0 (40바이트)
그 외 → V1 (48바이트)
```

#### Record Header

```
Offset  Size  Field       설명
──────  ────  ─────       ────
0       4     magic       0x87654321
4       4     bodyLength  body 크기 (바이트)
8       8     bodyOffset  WAL 내 논리적 오프셋
16      4     bodyCRC     body의 CRC32
20      4     headerCRC   header[0:20]의 CRC32
```

#### StreamRecordBatch Encoded (Record Body)

RecordBatch를 감싸는 AutoMQ의 envelope.

```
Offset  Size  Field       설명
──────  ────  ─────       ────
0       1     magic       0x22 (StreamRecordBatch 식별자)
1       8     streamId    AutoMQ 스트림 ID
9       8     epoch       리더 에포크
17      8     baseOffset  스트림 내 시작 오프셋
25      4     count       레코드 수
29      4     payloadLen  payload 크기
33      var   payload     ★ Kafka RecordBatch raw bytes ★
```

**핵심: offset 33부터의 payload가 Kafka RecordBatch와 byte-for-byte 동일하다.**

#### WAL의 메타데이터 레코드

일부 WAL 오브젝트에는 `StreamRecordBatch` 대신 메타데이터가 들어있다.
body magic은 동일하게 `0x22`이지만, payload 내용이 JSON이다.

```
payload 구조:
  [flags: 4 bytes] [typeNameLen: 1 byte] [typeName: N bytes] [JSON body]
```

타입 종류:
- `PARTITION` — 파티션 기본 정보
- `LOG` — **streamMap 포함** (`"log":1,"tim":2,"txn":-1`)
- `LEADER_EPOCH_CHECKPOINT` — 리더 에포크 정보

**주의:** 메타데이터 WAL은 compaction 후 삭제되므로 안정적인 매핑 소스가 아니다.

### 2.3 Compacted Object 바이너리 포맷

WAL이 compaction을 거치면 StreamSetObject 또는 StreamObject가 된다.

```
┌──────────────────┐
│  DataBlock 0     │  연속된 StreamRecordBatch들
├──────────────────┤
│  DataBlock 1     │
├──────────────────┤
│       ...        │
├──────────────────┤
│  DataBlock N     │
├──────────────────┤
│  IndexBlock      │  각 DataBlock의 위치/스트림/오프셋 범위
├──────────────────┤
│  Footer          │  IndexBlock 위치 등 메타
└──────────────────┘
```

#### DataBlock

각 DataBlock은 magic `0x5A` (90)로 시작하며, 내부에 StreamRecordBatch들이 연속 배치된다.
`ObjectReader.DataBlockGroup`으로 파싱하면 `StreamRecordBatch` 이터레이터를 얻는다.

#### IndexBlock

각 DataBlock에 대한 인덱스. `DataBlockIndex`는 다음 필드를 가진다:

```
- streamId:       어떤 스트림의 데이터인지
- startOffset:    시작 오프셋
- endOffsetDelta: 끝 오프셋 (상대값)
- recordCount:    레코드 수
- startPosition:  오브젝트 내 바이트 위치
- size:           DataBlock 크기
```

#### 파싱 방법 (s3stream 라이브러리 활용)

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

## 3. KRaft Metadata — 매핑의 SSOT

AutoMQ는 Kafka의 KRaft 프로토콜을 확장하여 스트림 메타데이터를 `__cluster_metadata` 토픽에 저장한다.

### 3.1 핵심 레코드 타입

```json
// Topic 이름 ↔ UUID 매핑
{"type":"TOPIC_RECORD","data":{"name":"test-topic","topicId":"JxPXZrSkRPW4KgsRQGlTzg"}}

// Stream ↔ Topic/Partition 매핑
// tags: key "0" = topicId (UUID), key "1" = partitionId
{"type":"S3_STREAM_RECORD","data":{
  "streamId":4,
  "streamState":1,
  "tags":[
    {"key":"0","value":"JxPXZrSkRPW4KgsRQGlTzg"},
    {"key":"1","value":"0"}
  ]
}}

// S3 오브젝트 등록
{"type":"S3_OBJECT_RECORD","data":{"objectId":0,"objectSize":2744173,"objectState":2}}

// StreamSetObject 등록
{"type":"S3_STREAM_SET_OBJECT_RECORD","data":{"nodeId":0,"objectId":0,"orderId":0}}
```

### 3.2 Stream → Topic/Partition 매핑 구축

```
TOPIC_RECORD:       topicId → topicName
S3_STREAM_RECORD:   streamId → topicId (tag 0) + partitionId (tag 1)
```

이 두 레코드를 조합하면:
```
streamId 4 → topicId "JxPXZrSkRPW4KgsRQGlTzg" → topicName "test-topic", partition 0
```

### 3.3 AutoMQ의 파티션당 스트림 할당

AutoMQ는 파티션마다 3개의 스트림을 할당한다:

```
파티션 생성 시:
  스트림 N   → metadata stream (ElasticLogMeta 저장)
  스트림 N+1 → data stream (RecordBatch 저장)     ← 이것이 실제 데이터
  스트림 N+2 → time index stream
```

`S3_STREAM_RECORD`의 `streamState=1` (OPENED)인 것만 활성 스트림이다.

### 3.4 파싱 방법

KRaft metadata 로그는 Kafka 바이너리 프로토콜로 인코딩되어 있어 직접 파싱이 어렵다.
`kafka-dump-log --cluster-metadata-decoder`의 JSON 출력을 파싱하는 방식을 사용한다.

```bash
docker exec bb-automq /opt/automq/kafka/bin/kafka-dump-log.sh \
  --files /tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log \
  --cluster-metadata-decoder
```

---

## 4. 변환 파이프라인

### 4.1 AutoMQ → Kafka (S3 → Log Segment)

```
                         ┌─ KRaft __cluster_metadata ─┐
                         │  TOPIC_RECORD              │
                         │  S3_STREAM_RECORD          │
                         │  S3_OBJECT_RECORD          │
                         └────────────┬───────────────┘
                                      │
                              streamId → topic/partition 매핑
                                      │
    S3 Bucket                         │
    ┌─────────────────┐               │
    │ Compacted Objects│──→ ObjectReader.BasicObjectInfo.parse()
    │ (영구 데이터)     │      → IndexBlock → DataBlockGroup
    ├─────────────────┤      → StreamRecordBatch.getPayload()
    │ WAL Objects     │──→ WalObjectParser.parse()           ──→ RawRecordBatch
    │ (최신 데이터)    │      → RecordHeader → StreamRecordBatch    (raw bytes 보존)
    └─────────────────┘      → payload 추출                         │
                                                                    │
                              ┌─────────────────────────────────────┘
                              │
                              ▼
                      PartitionData (IR)
                      ├── topic: "test-topic"        ← KRaft 매핑에서
                      ├── partition: 0
                      └── segments:
                          └── SegmentData
                              ├── baseOffset: 0
                              └── records: [RawRecordBatch, ...]
                                                │
                                                ▼
                      KafkaLogWriter
                      ├── .log:       RecordBatch raw bytes 순차 기록
                      ├── .index:     (relativeOffset, position) 쌍 생성
                      ├── .timeindex: (timestamp, relativeOffset) 쌍 생성
                      ├── .txnindex:  AbortedTxn 기록 (있는 경우)
                      └── leader-epoch-checkpoint 생성
```

### 4.2 Kafka → AutoMQ (Log Segment → S3)

```
    Kafka Data Directory
    ┌─────────────────┐
    │ .log            │──→ FileRecords.batches()
    │ .index          │──→ 8-byte 엔트리 파싱
    │ .timeindex      │──→ 12-byte 엔트리 파싱
    │ .txnindex       │──→ 32-byte 엔트리 파싱
    │ leader-epoch-*  │──→ 텍스트 파싱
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
      └── Records (반복):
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

### 4.3 변환 시 보존되는 것 / 재생성되는 것

| 항목 | Kafka → S3 | S3 → Kafka |
|------|------------|------------|
| RecordBatch raw bytes | **보존** (payload로 감싸기만 함) | **보존** (payload에서 추출) |
| .index 엔트리 | 사용 안 함 (S3에 불필요) | **재생성** (RecordBatch 위치에서 계산) |
| .timeindex 엔트리 | 사용 안 함 | **재생성** (RecordBatch 타임스탬프에서 계산) |
| .txnindex | IR에 보존 | IR에서 **복원** |
| leader-epoch-checkpoint | IR에 보존 | IR에서 **복원** |
| CRC | RecordBatch 내부 CRC 보존 | 그대로 유지 (재계산 불필요) |
| 압축 (gzip/snappy/lz4/zstd) | RecordBatch 내부에서 처리 | 그대로 유지 (변환기가 해제하지 않음) |
| streamId | 외부 매핑 필요 | KRaft에서 topic/partition으로 복원 |

---

## 5. 바이트 레벨 변환 예시

### 예시: 단일 RecordBatch의 Kafka → WAL → Kafka 변환

원본 Kafka .log의 RecordBatch (79 bytes):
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
...                          (나머지 레코드 데이터)
```

WAL Object로 변환 후:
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

[Kafka RecordBatch - 79 bytes, 원본과 byte-for-byte 동일]
69: 00 00 00 00 00 00 00 00  ← 원본 .log의 byte 0~78과 동일
71: 00 00 00 47
75: 00 00 00 00
79: 02
...
```

다시 Kafka로 변환할 때는 offset `0x69`부터 79바이트를 그대로 추출하면 원본 .log 파일과 동일하다.

---

## 6. 데이터 흐름 정리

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
│   이 메타데이터로:                                                   │
│   1. 어떤 stream이 어떤 topic/partition인지 알 수 있고              │
│   2. 어떤 S3 오브젝트에 데이터가 있는지 알 수 있다                  │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
           ┌───────────────────┴───────────────────┐
           │                                       │
           ▼                                       ▼
┌─────────────────────┐                ┌─────────────────────┐
│   S3 Compacted      │                │   S3 WAL Objects    │
│   Objects           │                │                     │
│                     │                │   (최신 10분 이내   │
│   (compaction 완료  │                │    데이터)          │
│    영구 데이터)      │                │                     │
│                     │                │   format:           │
│   format:           │                │   WAL Header        │
│   DataBlock[]       │                │   + RecordHeader    │
│   + IndexBlock      │                │   + SRB encoded     │
│   + Footer          │                │     (0x22 + 33B     │
│                     │                │      + payload)     │
│   파싱:             │                │                     │
│   BasicObjectInfo   │                │   파싱:             │
│   .parse() →        │                │   WAL Header 읽기   │
│   IndexBlock →      │                │   → Record 순회     │
│   DataBlockGroup    │                │   → SRB payload     │
│   → SRB.payload     │                │     추출            │
└─────────┬───────────┘                └──────────┬──────────┘
          │                                       │
          │        payload = Kafka RecordBatch     │
          │            (변환 없이 그대로)            │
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
                    │         순차 기록  │
                    │   .index: 재생성   │
                    │   .timeindex: 재생성│
                    │   checkpoint: 복원 │
                    └───────────────────┘
```

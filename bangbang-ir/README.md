# bangbang-ir

Kafka와 AutoMQ S3Stream 사이의 **중간 표현(Intermediate Representation)** 을 정의하는 모듈.

## 역할

양쪽 포맷 모두 Kafka `RecordBatch`를 원자 단위로 사용한다.
이 모듈은 RecordBatch raw bytes를 보존하면서 메타데이터(offset, index, leader epoch 등)를 담는 불변 데이터 클래스를 제공한다.

## 핵심 클래스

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
├── rawBuffer: ByteBuffer (read-only)  ← 원본 bytes 그대로
├── maxTimestamp
└── magic
```

## 설계 원칙

- 모든 클래스는 **불변(immutable)**
- `RawRecordBatch.rawBuffer`는 `asReadOnlyBuffer()`로 보호
- `List.copyOf()`, `Map.copyOf()`로 방어적 복사
- RecordBatch 내부를 파싱하거나 변환하지 않음 (zero-copy 원칙)

## 의존성

없음. 순수 Java 클래스만 사용.

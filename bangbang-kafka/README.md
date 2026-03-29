# bangbang-kafka

Kafka log segment 파일을 읽고 쓰는 모듈.

## 역할

Kafka 데이터 디렉토리의 `.log`, `.index`, `.timeindex`, `.txnindex`, `leader-epoch-checkpoint` 파일을 파싱하여 IR(`PartitionData`)로 변환하고, IR을 다시 Kafka log segment 파일로 기록한다.

## 핵심 클래스

| 클래스 | 역할 |
|--------|------|
| `KafkaLogReader` | 데이터 디렉토리 스캔 → `PartitionData` 리스트 반환 |
| `KafkaLogWriter` | `PartitionData` → 디렉토리/파일 생성 |
| `SegmentFileReader` | 단일 segment 파일 그룹 파싱 (.log, .index 등) |
| `SegmentFileWriter` | 단일 segment 파일 그룹 생성 |
| `CheckpointReader` | `leader-epoch-checkpoint` 텍스트 파싱 |
| `CheckpointWriter` | `leader-epoch-checkpoint` 텍스트 생성 |

## 파싱 방식

- `.log`: `FileRecords.batches()`로 batch boundary 파싱 + `ByteBuffer.slice()`로 raw bytes 추출
- `.index`: 8바이트 고정 엔트리 (relativeOffset 4 + position 4)
- `.timeindex`: 12바이트 고정 엔트리 (timestamp 8 + relativeOffset 4)
- `.txnindex`: 32바이트 고정 엔트리

## Roundtrip 보장

`Kafka Log → IR → Kafka Log` 변환이 byte-for-byte lossless임이 테스트로 검증됨.
RecordBatch의 CRC, 압축, producer metadata가 모두 원본 그대로 보존된다.

## 의존성

- `bangbang-ir`
- `com.automq:kafka-clients` (AutoMQ 호환 Kafka 클라이언트, `FileRecords` 등 사용)

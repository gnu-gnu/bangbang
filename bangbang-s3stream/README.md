# bangbang-s3stream

AutoMQ S3Stream 데이터를 읽고, Kafka log를 AutoMQ로 전송하는 모듈.

## 역할

### 읽기 (AutoMQ → IR)

S3(MinIO)의 compacted object와 WAL object에서 RecordBatch를 추출하여 IR로 변환한다.
KRaft `__cluster_metadata`에서 stream-to-topic 매핑을 추출하여 실제 토픽 이름으로 매핑한다.

### 쓰기 (Kafka → AutoMQ)

Kafka log segment에서 추출한 개별 Record를 `KafkaProducer` API로 AutoMQ 브로커에 전송한다.
전송 시 offset 매핑 테이블을 생성하여 원본-대상 offset 추적이 가능하다.

## 핵심 클래스

| 클래스 | 역할 |
|--------|------|
| `S3StreamReader` | S3에서 compacted + WAL object를 읽어 IR 반환 |
| `CompactedObjectParser` | StreamSetObject/StreamObject 파싱 (s3stream `ObjectReader` 활용) |
| `WalObjectParser` | WAL object 바이너리 파싱 |
| `KRaftMetadataParser` | `__cluster_metadata`에서 stream/topic/object 매핑 추출 |
| `ProducerBasedImporter` | IR → `KafkaProducer`로 AutoMQ에 전송 |
| `OffsetMappingTable` | 원본↔대상 offset 매핑 테이블 (TSV 저장/로드) |
| `S3ObjectInventory` | S3 버킷의 WAL/compacted object 목록 수집 |
| `S3Config` | S3/MinIO 접속 설정 |

### 참고: 실패한 접근 (코드 유지, 미사용)

| 클래스 | 역할 | 상태 |
|--------|------|------|
| `AutoMQControllerClient` | AutoMQ Controller 커스텀 API 호출 | NODE_EPOCH_EXPIRED로 실패 |
| `S3StreamWriter` | IR → WAL object → S3 업로드 | Controller commit 불가로 미사용 |
| `WalObjectBuilder` | WAL object 바이너리 빌드 | roundtrip 테스트에서만 사용 |
| `CompactedObjectBuilder` | Compacted object 바이너리 빌드 | Controller commit 불가로 미사용 |

실패 원인은 [docs/reverse-direction.md](../docs/reverse-direction.md)와 [docs/decision-log.md](../docs/decision-log.md) #19 참고.

## 의존성

- `bangbang-ir`
- `com.automq:kafka-clients` (AutoMQ 호환, 커스텀 S3 API 포함)
- `com.automq:s3stream` (`ObjectReader`, `DataBlockGroup` 등)
- `com.automq:kafka-core` (`ElasticLogMeta` 등)
- `software.amazon.awssdk:s3` (MinIO/S3 접근)
- `io.netty:netty-buffer` (s3stream transitive)
- `org.lz4:lz4-java` (Producer 압축)

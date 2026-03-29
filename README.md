# BangBang - Kafka <-> AutoMQ S3Stream Converter

[English](README.en.md)

Kafka log segment와 AutoMQ S3Stream 간 양방향 변환기.

## 양방향 변환 경로

### AutoMQ → Kafka (정방향)

S3의 compacted object + WAL에서 RecordBatch를 추출하여 Kafka log segment 파일로 변환한다.
RecordBatch raw bytes를 그대로 보존하므로 **byte-for-byte lossless**.

```
KRaft __cluster_metadata  →  stream ↔ topic/partition 매핑
S3 compacted objects      →  RecordBatch 추출 (ObjectReader)
S3 WAL objects            →  RecordBatch 추출 (WAL 파서)
         ↓
    PartitionData (IR)
         ↓
    Kafka log segments (.log, .index, .timeindex)
         ↓
    Kafka 브로커에 마운트 → consumer consume 가능
```

### Kafka → AutoMQ (역방향)

Kafka log segment 파일에서 RecordBatch를 추출하고, 개별 Record를 풀어
KafkaProducer API로 AutoMQ 브로커에 전송한다.

```
Kafka .log 파일  →  KafkaLogReader  →  RecordBatch  →  개별 Record 추출
         ↓
    KafkaProducer.send()  →  AutoMQ 브로커
         ↓
    AutoMQ가 S3 + KRaft에 자동 등록
```

**offset은 AutoMQ에서 재채번**되므로 원본과 달라진다.
이를 위해 **offset 매핑 테이블**을 생성하여 원본↔대상 offset 추적이 가능하다.

```
# offset-mapping.tsv
topic       partition  sourceOffset  targetOffset  timestamp
my-topic    0          0             5             1774745184671
my-topic    0          1             6             1774745184678
my-topic    0          2             7             1774745184678
```

### MirrorMaker2와의 차이

| | MirrorMaker2 | BangBang |
|---|---|---|
| 데이터 소스 | 원본 Kafka 클러스터 (live 필요) | 로컬 .log 파일 (오프라인 가능) |
| 원본 부하 | Consumer로 읽으므로 부하 발생 | 부하 없음 (파일 직접 읽기) |
| 속도 | Consumer throughput 제한 | 디스크 I/O 속도 |
| Offset 보존 | 불가 (재채번, 매핑 제공) | 불가 (재채번, 매핑 제공) |
| 설정 | Connector 설정 + 관리 | CLI 한 줄 |

## 모듈 구조

| 모듈 | 역할 |
|------|------|
| `bangbang-ir` | 중간 표현 (PartitionData, SegmentData, RawRecordBatch 등) |
| `bangbang-kafka` | Kafka log segment Reader/Writer |
| `bangbang-s3stream` | S3Stream Reader, Producer 기반 Importer, KRaft 파서, Offset 매핑 |
| `bangbang-cli` | CLI (kafka2automq, automq2kafka, inspect) |

## 사전 요구사항

- Java 17+
- Maven 3.9+
- Docker & Docker Compose

## 빠른 시작

### 1. 인프라 기동

```bash
cp .env.example .env
docker compose up -d
```

| 서비스 | 포트 | 설명 |
|--------|------|------|
| AutoMQ | `localhost:19092` | S3 기반 Kafka 호환 브로커 |
| Kafka | `localhost:29092` | 일반 Apache Kafka (KRaft) |
| MinIO Console | `localhost:9001` | S3 호환 오브젝트 스토리지 |
| Kafka UI | `localhost:9090` | 양쪽 클러스터 모니터링 |

### 2. AutoMQ 의존성 설치

```bash
./scripts/install-automq-deps.sh
```

### 3. 빌드

```bash
mvn clean install
```

### 4. 사용 예시

```bash
JAR=bangbang-cli/target/bangbang-cli-0.1.0-SNAPSHOT.jar

# Kafka log inspect
java -jar $JAR inspect --kafka-dir /path/to/test-topic-0

# S3 오브젝트 inspect
java -jar $JAR inspect \
  --s3-endpoint http://localhost:9000 \
  --s3-access-key minioadmin --s3-secret-key minioadmin

# AutoMQ → Kafka 변환 (정방향)
java -jar $JAR automq2kafka \
  --output-dir /path/to/output \
  --s3-endpoint http://localhost:9000 \
  --s3-access-key minioadmin --s3-secret-key minioadmin

# Kafka → AutoMQ 변환 (역방향, Producer API 경유)
java -jar $JAR kafka2automq \
  --kafka-data-dir /path/to/kafka/data \
  --bootstrap-servers localhost:19092 \
  --offset-mapping /path/to/offset-mapping.tsv
```

## 테스트

```bash
# 전체 E2E (clean 인프라 + 빌드 + 양방향 검증, 약 3분)
./scripts/run-e2e-tests.sh

# 단위 테스트만 (인프라 불필요)
mvn test

# 통합 테스트 (docker-compose 필요)
RUN_INTEGRATION_TESTS=true mvn test

# E2E 테스트 (양방향 실제 consume 검증)
RUN_E2E_TESTS=true mvn test
```

상세한 테스트 가이드는 [docs/testing.md](docs/testing.md) 참고.

## 검증 현황

| 시나리오 | 상태 |
|----------|------|
| Kafka Log → IR → Kafka Log (byte-for-byte roundtrip) | 통과 |
| WAL Builder → Parser (byte-for-byte roundtrip) | 통과 |
| AutoMQ S3 → Kafka Log → Kafka consumer consume | **통과** |
| Kafka Log → Producer → AutoMQ consumer consume | **통과** |
| Offset 매핑 테이블 생성 및 저장 | 통과 |

## 알려진 제약사항

- **역방향 offset 재채번**: Kafka → AutoMQ 시 offset이 새로 채번됨 (AutoMQ 설계상 한계). offset 매핑 테이블로 추적 가능.
- **KRaft 직접 등록 불가**: AutoMQ Controller API의 epoch 검증으로 인해 외부에서 S3 object를 직접 commit할 수 없음. Producer 경로만 사용 가능.
- **대용량 처리**: 현재 전체 데이터를 메모리에 로드. 대규모 데이터에서는 스트리밍 방식 개선 필요.
- **Netty Unsafe 경고**: Netty 4.x가 `sun.misc.Unsafe`를 사용하므로 Java 25+에서 deprecation 경고가 발생한다. 빌드 시 JVM 인자(`--sun-misc-unsafe-memory-access=allow`)로 허용 처리하고 있으며, 향후 Netty가 Unsafe 의존을 제거하면 해당 인자를 삭제하면 된다.

## 문서

| 문서 | 내용 |
|------|------|
| [ARCHITECTURE.md](ARCHITECTURE.md) | 초기 설계 문서 |
| [docs/format-guide.md](docs/format-guide.md) | Kafka/AutoMQ 바이너리 포맷 상세 가이드 |
| [docs/testing.md](docs/testing.md) | 테스트 계층별 실행 방법 |
| [docs/reverse-direction.md](docs/reverse-direction.md) | 역방향 변환 기술 분석 및 대안 평가 |
| [docs/decision-log.md](docs/decision-log.md) | 의사결정 기록 (20개 이슈) |

## 라이선스

Apache License 2.0 - [LICENSE](LICENSE) 참고.

# BangBang 테스트 가이드

## 빠른 시작: E2E 테스트 스크립트

인프라 초기화부터 양방향 E2E 검증까지 한 번에 실행:

```bash
./scripts/run-e2e-tests.sh
```

옵션:

```bash
./scripts/run-e2e-tests.sh --skip-infra     # 인프라 초기화 생략 (이미 떠있을 때)
./scripts/run-e2e-tests.sh --forward-only    # 정방향만 (AutoMQ → Kafka)
./scripts/run-e2e-tests.sh --reverse-only    # 역방향만 (Kafka → AutoMQ)
```

스크립트가 수행하는 단계:
1. `docker compose down -v` + `docker compose up -d` (clean 인프라)
2. `install-automq-deps.sh` + `mvn clean install` (의존성 + 빌드)
3. 단위 테스트 (Level 1)
4. 정방향 E2E: AutoMQ에 produce → S3에서 읽기 → Kafka log 변환 → Kafka consume
5. 역방향 E2E: Kafka에 produce → log 추출 → Producer API → AutoMQ consume

## 수동 테스트

### 사전 준비

```bash
# 1. 인프라 기동
docker compose up -d

# 2. AutoMQ 의존성 설치 (최초 1회)
./scripts/install-automq-deps.sh

# 3. 빌드
mvn clean install -DskipTests
```

## 테스트 계층

### Level 1: 단위 테스트 (in-memory, 인프라 불필요)

가장 빠르게 돌 수 있는 테스트. 변환 로직의 정합성을 byte-for-byte로 검증한다.

```bash
mvn test
```

| 테스트 | 모듈 | 검증 내용 |
|--------|------|----------|
| `KafkaLogReaderTest` | bangbang-kafka | Kafka log segment 파싱 정상 동작 |
| `KafkaRoundtripTest` | bangbang-kafka | Kafka Log → IR → Kafka Log byte-for-byte lossless |
| `WalRoundtripTest` | bangbang-s3stream | WAL Builder → Parser byte-for-byte lossless |
| `EndToEndTest` | bangbang-cli | Kafka Log → WAL → Kafka Log 전체 경로 무손실 |

#### 테스트 데이터 준비

Level 1 테스트 중 일부는 `/tmp/kafka-test-data`에 실제 Kafka 로그 파일이 필요하다.

```bash
# Kafka에 테스트 메시지 produce
for i in $(seq 1 10); do echo "msg-$i"; done | \
  docker exec -i bb-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic test-topic

# 로그 파일 추출
mkdir -p /tmp/kafka-test-data
docker cp bb-kafka:/var/lib/kafka/data/test-topic-0/ /tmp/kafka-test-data/test-topic-0/
```

데이터가 없으면 해당 테스트는 `@EnabledIf`로 자동 스킵된다.

---

### Level 2: 통합 테스트 (docker-compose 환경 필요)

실제 AutoMQ의 S3 오브젝트와 KRaft metadata를 사용하는 테스트.
docker-compose 환경이 떠있어야 하며, 환경변수로 활성화한다.

```bash
RUN_INTEGRATION_TESTS=true mvn test
```

| 테스트 | 모듈 | 검증 내용 |
|--------|------|----------|
| `WalObjectParserTest` | bangbang-s3stream | 실제 AutoMQ WAL 오브젝트 바이너리 파싱 |
| `KRaftMetadataParserTest` | bangbang-s3stream | KRaft `__cluster_metadata`에서 stream→topic 매핑 추출 |
| `S3ToKafkaTest` | bangbang-cli | S3 WAL → Kafka Log 변환 (매핑 없이) |
| `S3ToKafkaWithMappingTest` | bangbang-cli | **전체 파이프라인**: KRaft 매핑 + S3(compacted+WAL) → Kafka Log |

#### 통합 테스트 전 확인사항

- `docker compose ps`로 `bb-automq`, `bb-kafka`, `bb-minio` 모두 healthy인지 확인
- AutoMQ에 데이터가 있어야 함 (test-topic, convert-test 등)

```bash
# AutoMQ에 테스트 메시지가 없으면 추가
for i in $(seq 1 5); do echo "automq-msg-$i"; done | \
  docker exec -i bb-automq /opt/automq/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic convert-test
```

---

### Level 3: 소비자 검증 (수동, 변환 결과를 실제 브로커에서 consume)

변환된 Kafka log segment를 실제 Kafka 브로커에 마운트하여 consumer가 정상적으로 메시지를 읽을 수 있는지 확인한다. 이 테스트는 아직 자동화되어 있지 않다.

```bash
# 1. S3 → Kafka Log 변환 (전체 파이프라인)
#    KRaft metadata dump 먼저 추출
docker exec bb-automq /opt/automq/kafka/bin/kafka-dump-log.sh \
  --files /tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log \
  --cluster-metadata-decoder > /tmp/kraft-dump.txt

# 2. CLI로 변환 실행
java -jar bangbang-cli/target/bangbang-cli-0.1.0-SNAPSHOT.jar \
  automq2kafka \
  --output-dir /tmp/converted \
  --s3-endpoint http://localhost:9000 \
  --s3-access-key minioadmin \
  --s3-secret-key minioadmin

# 3. 변환된 로그를 Kafka 컨테이너에 복사 (기존 데이터 백업)
docker exec bb-kafka cp -r /var/lib/kafka/data/test-topic-0 /var/lib/kafka/data/test-topic-0.bak
docker cp /tmp/converted/test-topic-0/ bb-kafka:/var/lib/kafka/data/test-topic-0/

# 4. Kafka 재시작
docker restart bb-kafka

# 5. Consumer로 메시지 확인
docker exec bb-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic test-topic --from-beginning --max-messages 10 --timeout-ms 10000

# 6. 원본 AutoMQ 메시지와 비교
docker exec bb-automq /opt/automq/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic test-topic --from-beginning --max-messages 10 --timeout-ms 10000
```

**성공 기준**: 5번과 6번의 메시지 내용, 순서가 동일해야 한다.

---

## 테스트 흐름 요약

```
Level 1 (단위)           Level 2 (통합)              Level 3 (소비자)
─────────────          ──────────────             ───────────────
Kafka roundtrip  ←───  WAL 파싱 from S3     ←───  Kafka broker consume
WAL roundtrip    ←───  KRaft metadata 파싱   ←───  메시지 내용 비교
E2E in-memory    ←───  전체 파이프라인 E2E   ←───  원본 vs 변환 diff
```

- Level 1 실패 → 변환 로직 버그 (byte 단위 문제)
- Level 2 실패 → S3/WAL/KRaft 포맷 호환성 문제
- Level 3 실패 → Kafka 브로커의 로그 복원 호환성 문제 (index, checkpoint 등)

## 특정 테스트만 실행

```bash
# 특정 테스트 클래스
mvn test -pl bangbang-kafka -Dtest=KafkaRoundtripTest

# 특정 메서드
mvn test -pl bangbang-s3stream -Dtest=KRaftMetadataParserTest#shouldParseStreamToTopicMapping

# 통합 테스트만
RUN_INTEGRATION_TESTS=true mvn test -pl bangbang-cli -Dtest=S3ToKafkaWithMappingTest
```

## 트러블슈팅

### 테스트 데이터가 없어서 스킵됨
```
Tests run: 0, Failures: 0, Errors: 0, Skipped: 2
```
→ `/tmp/kafka-test-data` 준비 필요. 위의 "테스트 데이터 준비" 참고.

### WAL에서 데이터가 안 나옴
AutoMQ는 10분마다 compaction하여 WAL을 정리한다. 오래된 데이터는 compacted object에만 존재.
→ 새 메시지를 produce한 직후 테스트하거나, compacted object 파싱이 포함된 `S3ToKafkaWithMappingTest`를 사용.

### KRaft metadata 파싱 실패
KRaft 로그는 바이너리 인코딩이라 직접 파싱 불가. `kafka-dump-log --cluster-metadata-decoder` 출력을 파싱하는 방식이므로 AutoMQ 컨테이너(`bb-automq`)가 떠있어야 한다.

### `commons-lang3` 또는 `netty` ClassNotFoundException
AutoMQ s3stream JAR의 transitive 의존성. `mvn install -DskipTests` 재실행.

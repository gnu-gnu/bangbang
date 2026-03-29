# bangbang-cli

BangBang의 CLI (Command Line Interface) 모듈.

## 서브커맨드

### `automq2kafka` — AutoMQ → Kafka 변환 (정방향)

S3에서 AutoMQ 데이터를 읽어 Kafka log segment 파일로 변환한다.

```bash
java -jar bangbang-cli-0.1.0-SNAPSHOT.jar automq2kafka \
  --output-dir /path/to/output \
  --s3-endpoint http://localhost:9000 \
  --s3-access-key minioadmin \
  --s3-secret-key minioadmin
```

### `kafka2automq` — Kafka → AutoMQ 변환 (역방향)

Kafka log segment 파일에서 메시지를 추출하여 Producer API로 AutoMQ에 전송한다.
offset 매핑 테이블을 생성하여 원본↔대상 offset 추적이 가능하다.

```bash
java -jar bangbang-cli-0.1.0-SNAPSHOT.jar kafka2automq \
  --kafka-data-dir /path/to/kafka/data \
  --bootstrap-servers localhost:19092 \
  --offset-mapping /path/to/offset-mapping.tsv
```

### `inspect` — 데이터 조사

Kafka log 또는 S3 WAL object의 내용을 출력한다.

```bash
# Kafka log inspect
java -jar bangbang-cli-0.1.0-SNAPSHOT.jar inspect \
  --kafka-dir /path/to/test-topic-0

# S3 WAL inspect
java -jar bangbang-cli-0.1.0-SNAPSHOT.jar inspect \
  --s3-endpoint http://localhost:9000 \
  --s3-access-key minioadmin --s3-secret-key minioadmin \
  --limit 5
```

## 패키징

`maven-shade-plugin`으로 fat JAR을 생성한다.

```bash
mvn package -pl bangbang-cli
java -jar bangbang-cli/target/bangbang-cli-0.1.0-SNAPSHOT.jar --help
```

## 의존성

- `bangbang-kafka` (Kafka log Reader/Writer)
- `bangbang-s3stream` (S3Stream Reader, Producer Importer)
- `info.picocli:picocli` (CLI 프레임워크)

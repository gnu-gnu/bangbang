[한국어](../testing.md)

# BangBang Testing Guide

## Quick Start: E2E Test Script

Run everything from infrastructure initialization to bidirectional E2E verification in one shot:

```bash
./scripts/run-e2e-tests.sh
```

Options:

```bash
./scripts/run-e2e-tests.sh --skip-infra     # Skip infrastructure initialization (when already running)
./scripts/run-e2e-tests.sh --forward-only    # Forward only (AutoMQ → Kafka)
./scripts/run-e2e-tests.sh --reverse-only    # Reverse only (Kafka → AutoMQ)
```

Steps performed by the script:
1. `docker compose down -v` + `docker compose up -d` (clean infrastructure)
2. `install-automq-deps.sh` + `mvn clean install` (dependencies + build)
3. Unit tests (Level 1)
4. Forward E2E: Produce to AutoMQ → Read from S3 → Convert to Kafka log → Kafka consume
5. Reverse E2E: Produce to Kafka → Extract log → Producer API → AutoMQ consume

## Manual Testing

### Prerequisites

```bash
# 1. Start infrastructure
docker compose up -d

# 2. Install AutoMQ dependencies (first time only)
./scripts/install-automq-deps.sh

# 3. Build
mvn clean install -DskipTests
```

## Test Tiers

### Level 1: Unit Tests (in-memory, no infrastructure required)

The fastest tests to run. Verifies conversion logic correctness byte-for-byte.

```bash
mvn test
```

| Test | Module | Verification |
|------|--------|------------|
| `KafkaLogReaderTest` | bangbang-kafka | Kafka log segment parsing works correctly |
| `KafkaRoundtripTest` | bangbang-kafka | Kafka Log → IR → Kafka Log byte-for-byte lossless |
| `WalRoundtripTest` | bangbang-s3stream | WAL Builder → Parser byte-for-byte lossless |
| `EndToEndTest` | bangbang-cli | Kafka Log → WAL → Kafka Log full path lossless |

#### Test Data Preparation

Some Level 1 tests require actual Kafka log files in `/tmp/kafka-test-data`.

```bash
# Produce test messages to Kafka
for i in $(seq 1 10); do echo "msg-$i"; done | \
  docker exec -i bb-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic test-topic

# Extract log files
mkdir -p /tmp/kafka-test-data
docker cp bb-kafka:/var/lib/kafka/data/test-topic-0/ /tmp/kafka-test-data/test-topic-0/
```

If the data is not present, the relevant tests are automatically skipped via `@EnabledIf`.

---

### Level 2: Integration Tests (docker-compose environment required)

Tests that use actual AutoMQ S3 objects and KRaft metadata.
The docker-compose environment must be running, and tests are activated via environment variable.

```bash
RUN_INTEGRATION_TESTS=true mvn test
```

| Test | Module | Verification |
|------|--------|------------|
| `WalObjectParserTest` | bangbang-s3stream | Parsing actual AutoMQ WAL object binaries |
| `KRaftMetadataParserTest` | bangbang-s3stream | Extracting stream→topic mapping from KRaft `__cluster_metadata` |
| `S3ToKafkaTest` | bangbang-cli | S3 WAL → Kafka Log conversion (without mapping) |
| `S3ToKafkaWithMappingTest` | bangbang-cli | **Full pipeline**: KRaft mapping + S3(compacted+WAL) → Kafka Log |

#### Pre-checks for Integration Tests

- Verify that `bb-automq`, `bb-kafka`, `bb-minio` are all healthy via `docker compose ps`
- AutoMQ must contain data (test-topic, convert-test, etc.)

```bash
# Add test messages to AutoMQ if not present
for i in $(seq 1 5); do echo "automq-msg-$i"; done | \
  docker exec -i bb-automq /opt/automq/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic convert-test
```

---

### Level 3: Consumer Verification (manual, consume conversion results from actual broker)

Mount the converted Kafka log segments on an actual Kafka broker and verify that a consumer can read messages correctly. This test is not yet automated.

```bash
# 1. S3 → Kafka Log conversion (full pipeline)
#    First extract the KRaft metadata dump
docker exec bb-automq /opt/automq/kafka/bin/kafka-dump-log.sh \
  --files /tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log \
  --cluster-metadata-decoder > /tmp/kraft-dump.txt

# 2. Run conversion via CLI
java -jar bangbang-cli/target/bangbang-cli-0.1.0-SNAPSHOT.jar \
  automq2kafka \
  --output-dir /tmp/converted \
  --s3-endpoint http://localhost:9000 \
  --s3-access-key minioadmin \
  --s3-secret-key minioadmin

# 3. Copy converted logs to Kafka container (backup existing data)
docker exec bb-kafka cp -r /var/lib/kafka/data/test-topic-0 /var/lib/kafka/data/test-topic-0.bak
docker cp /tmp/converted/test-topic-0/ bb-kafka:/var/lib/kafka/data/test-topic-0/

# 4. Restart Kafka
docker restart bb-kafka

# 5. Verify messages with consumer
docker exec bb-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic test-topic --from-beginning --max-messages 10 --timeout-ms 10000

# 6. Compare with original AutoMQ messages
docker exec bb-automq /opt/automq/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic test-topic --from-beginning --max-messages 10 --timeout-ms 10000
```

**Success criteria**: The message content and order from steps 5 and 6 must be identical.

---

## Test Flow Summary

```
Level 1 (Unit)           Level 2 (Integration)       Level 3 (Consumer)
─────────────          ──────────────             ───────────────
Kafka roundtrip  ←───  WAL parsing from S3  ←───  Kafka broker consume
WAL roundtrip    ←───  KRaft metadata parse ←───  Message content comparison
E2E in-memory    ←───  Full pipeline E2E    ←───  Original vs converted diff
```

- Level 1 failure → Conversion logic bug (byte-level issue)
- Level 2 failure → S3/WAL/KRaft format compatibility issue
- Level 3 failure → Kafka broker log restoration compatibility issue (index, checkpoint, etc.)

## Running Specific Tests

```bash
# Specific test class
mvn test -pl bangbang-kafka -Dtest=KafkaRoundtripTest

# Specific method
mvn test -pl bangbang-s3stream -Dtest=KRaftMetadataParserTest#shouldParseStreamToTopicMapping

# Integration tests only
RUN_INTEGRATION_TESTS=true mvn test -pl bangbang-cli -Dtest=S3ToKafkaWithMappingTest
```

## Troubleshooting

### Tests skipped due to missing test data
```
Tests run: 0, Failures: 0, Errors: 0, Skipped: 2
```
→ `/tmp/kafka-test-data` needs to be prepared. See "Test Data Preparation" above.

### No data coming from WAL
AutoMQ compacts every 10 minutes and cleans up WAL. Old data only exists in compacted objects.
→ Test immediately after producing new messages, or use `S3ToKafkaWithMappingTest` which includes compacted object parsing.

### KRaft metadata parsing failure
KRaft logs are binary-encoded and cannot be parsed directly. The approach parses the output of `kafka-dump-log --cluster-metadata-decoder`, so the AutoMQ container (`bb-automq`) must be running.

### `commons-lang3` or `netty` ClassNotFoundException
Transitive dependency of AutoMQ s3stream JAR. Re-run `mvn install -DskipTests`.

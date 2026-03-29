# BangBang - Kafka <-> AutoMQ S3Stream Converter

[한국어](README.md)

Bidirectional converter between Kafka log segments and AutoMQ S3Stream.

## Bidirectional Conversion Paths

### AutoMQ → Kafka (Forward)

Extracts RecordBatch from S3 compacted objects + WAL and converts them into Kafka log segment files.
RecordBatch raw bytes are preserved as-is — **byte-for-byte lossless**.

```
KRaft __cluster_metadata  →  stream ↔ topic/partition mapping
S3 compacted objects      →  RecordBatch extraction (ObjectReader)
S3 WAL objects            →  RecordBatch extraction (WAL parser)
         ↓
    PartitionData (IR)
         ↓
    Kafka log segments (.log, .index, .timeindex)
         ↓
    Mount on Kafka broker → consumer can consume
```

### Kafka → AutoMQ (Reverse)

Extracts RecordBatch from Kafka log segment files, unpacks individual Records,
and sends them to AutoMQ broker via KafkaProducer API.

```
Kafka .log file  →  KafkaLogReader  →  RecordBatch  →  Individual Records
         ↓
    KafkaProducer.send()  →  AutoMQ broker
         ↓
    AutoMQ auto-registers in S3 + KRaft
```

**Offsets are reassigned by AutoMQ**, so they differ from the original.
An **offset mapping table** is generated to track original↔target offset correspondence.

```
# offset-mapping.tsv
topic       partition  sourceOffset  targetOffset  timestamp
my-topic    0          0             5             1774745184671
my-topic    0          1             6             1774745184678
```

### Comparison with MirrorMaker2

| | MirrorMaker2 | BangBang |
|---|---|---|
| Data source | Live Kafka cluster (must be running) | Local .log files (offline capable) |
| Source cluster load | Consumer reads cause load | Zero load (direct file read) |
| Speed | Limited by consumer throughput | Disk I/O speed |
| Offset preservation | No (reassigned, mapping provided) | No (reassigned, mapping provided) |
| Configuration | Connector setup + management | Single CLI command |

## Module Structure

| Module | Role |
|--------|------|
| `bangbang-ir` | Intermediate Representation (PartitionData, SegmentData, RawRecordBatch, etc.) |
| `bangbang-kafka` | Kafka log segment Reader/Writer |
| `bangbang-s3stream` | S3Stream Reader, Producer-based Importer, KRaft parser, Offset mapping |
| `bangbang-cli` | CLI (kafka2automq, automq2kafka, inspect) |

## Prerequisites

- Java 17+
- Maven 3.9+
- Docker & Docker Compose

## Quick Start

### 1. Start Infrastructure

```bash
cp .env.example .env
docker compose up -d
```

| Service | Port | Description |
|---------|------|-------------|
| AutoMQ | `localhost:19092` | S3-backed Kafka-compatible broker |
| Kafka | `localhost:29092` | Standard Apache Kafka (KRaft) |
| MinIO Console | `localhost:9001` | S3-compatible object storage |
| Kafka UI | `localhost:9090` | Monitoring for both clusters |

### 2. Install AutoMQ Dependencies

```bash
./scripts/install-automq-deps.sh
```

### 3. Build

```bash
mvn clean install
```

### 4. Usage

```bash
JAR=bangbang-cli/target/bangbang-cli-0.1.0-SNAPSHOT.jar

# Inspect Kafka log
java -jar $JAR inspect --kafka-dir /path/to/test-topic-0

# Inspect S3 objects
java -jar $JAR inspect \
  --s3-endpoint http://localhost:9000 \
  --s3-access-key minioadmin --s3-secret-key minioadmin

# AutoMQ → Kafka (forward)
java -jar $JAR automq2kafka \
  --output-dir /path/to/output \
  --s3-endpoint http://localhost:9000 \
  --s3-access-key minioadmin --s3-secret-key minioadmin

# Kafka → AutoMQ (reverse, via Producer API)
java -jar $JAR kafka2automq \
  --kafka-data-dir /path/to/kafka/data \
  --bootstrap-servers localhost:19092 \
  --offset-mapping /path/to/offset-mapping.tsv
```

## Testing

```bash
# Full E2E (clean infra + build + bidirectional verification, ~3 min)
./scripts/run-e2e-tests.sh

# Unit tests only (no infra needed)
mvn test

# Integration tests (docker-compose required)
RUN_INTEGRATION_TESTS=true mvn test

# E2E tests (bidirectional consume verification)
RUN_E2E_TESTS=true mvn test
```

See [docs/en/testing.md](docs/en/testing.md) for the full testing guide.

## Verification Status

| Scenario | Status |
|----------|--------|
| Kafka Log → IR → Kafka Log (byte-for-byte roundtrip) | Passed |
| WAL Builder → Parser (byte-for-byte roundtrip) | Passed |
| AutoMQ S3 → Kafka Log → Kafka consumer consume | **Passed** |
| Kafka Log → Producer → AutoMQ consumer consume | **Passed** |
| Offset mapping table generation and persistence | Passed |

## Known Limitations

- **Reverse offset reassignment**: Offsets are reassigned when importing Kafka → AutoMQ (AutoMQ design limitation). Offset mapping table enables tracking.
- **No direct KRaft registration**: AutoMQ Controller API enforces epoch verification, preventing external S3 object commit. Only Producer path is available.
- **Memory usage**: Currently loads all data into memory. Streaming mode needed for large-scale data.
- **Netty Unsafe warning**: Netty 4.x uses `sun.misc.Unsafe`, which triggers deprecation warnings on Java 25+. The build suppresses this via JVM argument (`--sun-misc-unsafe-memory-access=allow`). This can be removed once Netty drops its Unsafe dependency.

## Documentation

| Document | Content |
|----------|---------|
| [ARCHITECTURE.md](ARCHITECTURE.md) | Initial design document |
| [docs/en/format-guide.md](docs/en/format-guide.md) | Kafka/AutoMQ binary format detailed guide |
| [docs/en/testing.md](docs/en/testing.md) | Test levels and execution guide |
| [docs/en/reverse-direction.md](docs/en/reverse-direction.md) | Reverse direction analysis and alternatives |
| [docs/en/decision-log.md](docs/en/decision-log.md) | Decision log (20 issues) |

## License

Apache License 2.0 - See [LICENSE](LICENSE).

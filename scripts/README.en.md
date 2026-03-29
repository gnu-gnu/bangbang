[한국어](README.md)

# scripts

Build and infrastructure utility scripts.

## install-automq-deps.sh

Extracts JAR files from the AutoMQ Docker image and installs them in the local Maven repository.
Required to use AutoMQ-specific JARs that are not available on Maven Central.

### Prerequisites

- The `bb-automq` container must be running (`docker compose up -d`)
- Maven must be installed

### Installed JARs

| Artifact | Source | Purpose |
|----------|--------|---------|
| `com.automq:s3stream:3.9.0-automq1.5.5` | `s3stream-3.9.0.jar` | S3Stream object reading/writing |
| `com.automq:kafka-core:3.9.0-automq1.5.5` | `kafka_2.13-3.9.0.jar` | ElasticLogMeta, etc. |
| `com.automq:kafka-clients:3.9.0-automq1.5.5` | `kafka-clients-3.9.0.jar` | Kafka standard API + AutoMQ custom S3 API |

### Usage

```bash
./scripts/install-automq-deps.sh
```

## run-e2e-tests.sh

Runs bidirectional E2E tests from a clean state.
Proceeds in order: infrastructure initialization → dependency installation → build → unit tests → forward E2E → reverse E2E.

### Usage

```bash
# Full run (approximately 3 minutes)
./scripts/run-e2e-tests.sh

# Skip infrastructure initialization (when already running)
./scripts/run-e2e-tests.sh --skip-infra

# Single direction only
./scripts/run-e2e-tests.sh --forward-only
./scripts/run-e2e-tests.sh --reverse-only
```

### Steps Performed

1. `docker compose down -v` → `docker compose up -d`
2. `install-automq-deps.sh` → `mvn clean install`
3. `mvn test` (unit tests)
4. Produce to AutoMQ → Convert from S3 → Consume from Kafka (forward)
5. Produce to Kafka → Extract log → Send via Producer to AutoMQ → Consume from AutoMQ (reverse)

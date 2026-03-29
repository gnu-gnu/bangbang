[한국어](README.md)

# bangbang-cli

BangBang's CLI (Command Line Interface) module.

## Subcommands

### `automq2kafka` — AutoMQ → Kafka Conversion (Forward)

Reads AutoMQ data from S3 and converts it to Kafka log segment files.

```bash
java -jar bangbang-cli-0.1.0-SNAPSHOT.jar automq2kafka \
  --output-dir /path/to/output \
  --s3-endpoint http://localhost:9000 \
  --s3-access-key minioadmin \
  --s3-secret-key minioadmin
```

### `kafka2automq` — Kafka → AutoMQ Conversion (Reverse)

Extracts messages from Kafka log segment files and sends them to AutoMQ via Producer API.
Generates an offset mapping table for tracking original↔target offset correspondence.

```bash
java -jar bangbang-cli-0.1.0-SNAPSHOT.jar kafka2automq \
  --kafka-data-dir /path/to/kafka/data \
  --bootstrap-servers localhost:19092 \
  --offset-mapping /path/to/offset-mapping.tsv
```

### `inspect` — Data Inspection

Prints the contents of a Kafka log or S3 WAL object.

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

## Packaging

A fat JAR is generated using `maven-shade-plugin`.

```bash
mvn package -pl bangbang-cli
java -jar bangbang-cli/target/bangbang-cli-0.1.0-SNAPSHOT.jar --help
```

## Dependencies

- `bangbang-kafka` (Kafka log Reader/Writer)
- `bangbang-s3stream` (S3Stream Reader, Producer Importer)
- `info.picocli:picocli` (CLI framework)

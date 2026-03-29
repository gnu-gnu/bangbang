[한국어](README.md)

# bangbang-s3stream

Module for reading AutoMQ S3Stream data and sending Kafka logs to AutoMQ.

## Role

### Reading (AutoMQ → IR)

Extracts RecordBatches from compacted objects and WAL objects in S3 (MinIO) and converts them to IR.
Extracts stream-to-topic mapping from KRaft `__cluster_metadata` and maps to actual topic names.

### Writing (Kafka → AutoMQ)

Sends individual Records extracted from Kafka log segments to the AutoMQ broker via `KafkaProducer` API.
Generates an offset mapping table during transmission for tracking original-to-target offset correspondence.

## Core Classes

| Class | Role |
|-------|------|
| `S3StreamReader` | Reads compacted + WAL objects from S3 and returns IR |
| `CompactedObjectParser` | Parses StreamSetObject/StreamObject (using s3stream `ObjectReader`) |
| `WalObjectParser` | Parses WAL object binary |
| `KRaftMetadataParser` | Extracts stream/topic/object mapping from `__cluster_metadata` |
| `ProducerBasedImporter` | IR → Sends to AutoMQ via `KafkaProducer` |
| `OffsetMappingTable` | Original↔target offset mapping table (TSV save/load) |
| `S3ObjectInventory` | Collects WAL/compacted object list from S3 bucket |
| `S3Config` | S3/MinIO connection settings |

### Note: Failed Approaches (code retained, unused)

| Class | Role | Status |
|-------|------|--------|
| `AutoMQControllerClient` | AutoMQ Controller custom API calls | Failed with NODE_EPOCH_EXPIRED |
| `S3StreamWriter` | IR → WAL object → S3 upload | Unused due to Controller commit failure |
| `WalObjectBuilder` | WAL object binary build | Used only in roundtrip tests |
| `CompactedObjectBuilder` | Compacted object binary build | Unused due to Controller commit failure |

See [docs/en/reverse-direction.md](../docs/en/reverse-direction.md) and [docs/en/decision-log.md](../docs/en/decision-log.md) #19 for failure details.

## Dependencies

- `bangbang-ir`
- `com.automq:kafka-clients` (AutoMQ-compatible, includes custom S3 APIs)
- `com.automq:s3stream` (`ObjectReader`, `DataBlockGroup`, etc.)
- `com.automq:kafka-core` (`ElasticLogMeta`, etc.)
- `software.amazon.awssdk:s3` (MinIO/S3 access)
- `io.netty:netty-buffer` (s3stream transitive)
- `org.lz4:lz4-java` (Producer compression)

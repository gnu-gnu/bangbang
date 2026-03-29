[한국어](../decision-log.md)

# BangBang Troubleshooting Log

Issues encountered during the project, recorded in chronological order.

---

## 1. Language Selection

**Problem:** ARCHITECTURE.md suggested Rust, but there is no official spec for the S3Stream object format, making reverse-engineering costly.

**Alternatives:**
- Rust: Best performance, but requires full reimplementation of S3Stream format
- Go: Some reuse possible with sarama, etc., but still requires reimplementation
- Java/Kotlin: Can directly use AutoMQ's s3stream JAR as a dependency

**Decision:** Java. Since AutoMQ is a Java project, `s3stream-3.9.0.jar` and `kafka_2.13-3.9.0.jar` can be used directly, reducing reverse-engineering cost to nearly zero. The user's familiarity with Java was also a factor.

**Result:** Resolved by creating a script that extracts JARs not available on Maven Central from the Docker image and installs them in local Maven.

---

## 2. AutoMQ JAR Transitive Dependency Missing

**Problem:** `s3stream-3.9.0.jar` depends on `commons-lang3`, `netty-buffer`, etc., but transitive dependencies are not included when installing locally.

**Symptom:** `NoClassDefFoundError: org/apache/commons/lang3/StringUtils`

**Resolution:** Added `commons-lang3`, `netty-buffer` as explicit dependencies in `bangbang-s3stream/pom.xml`.

**Lesson:** JARs extracted from Docker are installed without a POM, so transitive dependencies must be identified manually.

---

## 3. Kafka Log Reader — Double File Read + ByteBuffer.clear() Bug

**Problem:** `SegmentFileReader.readLogFile()` read the `.log` file twice — once via FileChannel and once via FileRecords.open(). Also, `wholeFile.clear()` was called inside the loop, causing the next iteration's position/limit to coincidentally work — unstable code.

**Discovery:** Found during code review.

**Resolution:** Used `ByteBuffer.slice(position, size)` for zero-copy slicing. Removed `clear()`. FileRecords is now used only for batch metadata parsing.

---

## 4. Index File (0,0) Entry Misparsing

**Problem:** Kafka's `.index` file is pre-allocated (10MB) and filled with zeros. If the first entry is `(0,0)`, the index is empty, but the code included the first `(0,0)` due to an `entries.isEmpty()` condition.

**Resolution:** Changed to unconditionally break on `(0,0)`.

---

## 5. WAL Object Parsing — Magic Code Mismatch

**Problem:** First attempt tried to parse WAL objects directly with s3stream's `DataBlockGroup`.

**Symptom:** `[FATAL] magic code mismatch, data is corrupted, expected 90, actual -19`

**Cause:** WAL objects do not use the `DataBlockGroup` format — they have their own WAL format (WALObjectHeader + RecordHeader + StreamRecordBatch).

**Resolution:** Analyzed actual binary structure via hexdump and implemented a dedicated WAL parser (`WalObjectParser`).

---

## 6. WAL Header V0/V1 Detection

**Problem:** Needed to distinguish whether a WAL object is 40 bytes (V0) or 48 bytes (V1). Both use the same magic (`0xEDCBA987`).

**Symptom:** Parsing as V0 (40 bytes) caused the first record position to be incorrect, extracting 0 batches.

**Resolution:** If `RecordHeader magic (0x87654321)` is present at offset 40, it's V0; otherwise V1 (trimOffset field added). Confirmed via hexdump that `0xFFFFFFFFFFFFFFFF` (trimOffset=-1) is the V1 marker.

---

## 7. StreamRecordBatch Payload vs Metadata Confusion

**Problem:** The payload of a StreamRecordBatch stored in WAL can be either a Kafka RecordBatch or AutoMQ metadata (JSON). Using `payloadLen > 57` to identify data worked until **a LOG metadata record had payloadLen of 206, which exceeds 57**.

**Symptom:** Attempting to parse metadata JSON as a Kafka RecordBatch → incorrect offset/timestamp values.

**Resolution:** Added validation checking whether the Kafka RecordBatch v2 magic byte (`0x02`) exists at payload offset 16.

---

## 8. WAL Metadata Instability — Deleted After Compaction

**Problem:** Attempted to extract stream→topic mapping from the `LOG` metadata (streamMap) stored in WAL, but AutoMQ cleans up (trims) WAL after compaction every 10 minutes, causing the initial metadata WAL to disappear.

**Symptom:** `WalMetadataExtractorTest` returned 0 mappings. The initial WAL objects (`wal/0-101`, `wal/101-457`) no longer existed in S3.

**Lesson:** WAL is just a write buffer, not the SSOT.

**Decision:** Abandoned the WAL metadata-based approach and switched to KRaft `__cluster_metadata` as the SSOT.

---

## 9. KRaft Metadata Log — Binary Encoding

**Problem:** Attempted to read KRaft `__cluster_metadata` log with `FileRecords` and parse as JSON, but the value is encoded in Kafka binary protocol, not JSON.

**Symptom:** Could not find `"type"` pattern in any record. topics/streams count: 0.

**Resolution:** Switched to parsing the JSON output of the `kafka-dump-log --cluster-metadata-decoder` command. Executed via `docker exec` inside the AutoMQ container.

**Drawback:** Requires a running container, may be slow for large logs. Can be improved with direct binary parsing in the future.

---

## 10. S3_STREAM_RECORD Tag Parsing — NumberFormatException

**Problem:** When extracting partitionId from `S3_STREAM_RECORD` tags using the `{"key":"1","value":"..."}` pattern, some records had non-numeric values (e.g., "d").

**Symptom:** `NumberFormatException: For input string: "d"`

**Cause:** Certain streams have identifiers other than partition IDs in their tags.

**Resolution:** Wrapped in `try-catch` to skip non-numeric values. Tags for actual data streams are always numeric.

---

## 11. Compacted Object Missing from S3 (Initially)

**Problem:** Only WAL objects existed in S3 with no compacted objects (StreamSetObject), so the forward conversion could not find `test-topic`/`convert-test` data.

**Cause:** Too little test data to reach the compaction threshold (`s3.wal.upload.threshold`=500MB). Compaction triggers only after time passes (`s3.stream.set.object.compaction.interval.minutes`=10 min).

**Resolution:** After sufficient time passed, 2 compacted objects were created. Implemented `CompactedObjectParser` using `ObjectReader.BasicObjectInfo.parse()` + `DataBlockGroup`.

---

## 12. Compacted Object Footer Structure Analysis

**Problem:** Parsing the entire compacted object directly with `DataBlockGroup` fails. The IndexBlock position must be read from the Footer first.

**Resolution:** Confirmed Footer structure via hexdump + `BasicObjectInfo.parse()` bytecode analysis:
```
Footer (last 48 bytes): dataBlockSize(8) + indexBlockSize(4) + reserved(28) + magic(8)
magic = 0x88E241B785F4CFF7
```
Parse the IndexBlock with `BasicObjectInfo.parse()`, then slice DataBlocks using each DataBlockIndex's startPosition/size and read them with `DataBlockGroup`.

---

## 13. Distinguishing metadata/data/time in Stream → Topic Mapping

**Problem:** AutoMQ allocates 3 streams per partition (metadata, log, time). The tags of `S3_STREAM_RECORD` contain the same topicId + partitionId for all three streams, so `getStreamToTopicMapping()` mapped all three streams to the same topic/partition.

**Symptom:** Forward conversion misidentified metadata stream data as data stream. Reverse committed data to the metadata stream, making it impossible to consume.

**Resolution:** Since the three stream IDs are allocated consecutively, the `(metadata=N, log=N+1, time=N+2)` pattern applies. After sorting, the second (N+1) is selected as the data stream.

**Future improvement:** Since `KVRECORD` contains the metadata streamId, parsing it would enable precise distinction.

---

## 14. True E2E (Forward) — Kafka File Permission Issue

**Problem:** After copying converted `.log` files to the Kafka container with `docker cp` and restarting, an `AccessDeniedException` occurred.

**Symptom:** `Shutdown broker because all log dirs have failed`

**Cause:** `docker cp` copies files with the host UID, making them unreadable by the process inside the container.

**Resolution:** Apply `chmod -R a+rw` before copying.

**Result:** True E2E passed — Messages published to AutoMQ were read from S3, converted to Kafka log, and the same messages were consumed by a Kafka consumer.

---

## 15. kafka-clients JAR Conflict

**Problem:** `bangbang-kafka` depended on Apache `kafka-clients:3.9.0`, while `bangbang-s3stream` depended on AutoMQ `kafka-clients:3.9.0-automq1.5.5`. When combined in `bangbang-cli`, the Apache version was loaded, and the AutoMQ-specific `ApiKeys.PREPARE_S3_OBJECT` field was missing.

**Symptom:** `NoSuchFieldError: Class org.apache.kafka.common.protocol.ApiKeys does not have member field 'PREPARE_S3_OBJECT'`

**Resolution:** Unified the dependency in `bangbang-kafka` to also use AutoMQ `kafka-clients`. The AutoMQ version is a superset compatible with Apache, so no existing code changes were needed.

---

## 16. AutoMQ Controller API — Broker Listener vs Controller Listener

**Problem:** Sent `PrepareS3Object` request to AutoMQ's EXTERNAL listener (19092) but got `No handler for request api key PREPARE_S3_OBJECT` error.

**Cause:** AutoMQ custom S3 APIs are only handled on the **CONTROLLER listener (9093)**.

**Resolution:** Added `19093:9093` port mapping in docker-compose. Added `controllerPort` parameter to `AutoMQControllerClient`.

---

## 17. Kafka Protocol Serialization — Manual vs serializeWithHeader

**Problem:** First attempt manually constructed the Kafka request frame (apiKey + apiVersion + correlationId + clientId + body). Server disconnected with `EOFException`.

**Cause:** Request Header v2 has additional fields like tagged fields, flexible version markers, etc., making manual construction incomplete.

**Resolution:** Used `AbstractRequest.serializeWithHeader(RequestHeader)` to generate the correct frame.

---

## 18. Response Header v1 — Tagged Fields Byte Skip

**Problem:** Parsed errorCode=255 from `PrepareS3Object` response. After the response's correlationId (4 bytes), there's a tagged fields varint (1 byte), shifting the body start by 1 byte.

**Resolution:** For Response Header v1 (flexible version), always skip 5 bytes (correlationId 4 + tagged fields varint 1).

---

## 19. Fundamental Barrier for Reverse Conversion — KRaft Metadata Registration

### Background: Why the reverse direction is harder than forward

Why forward (AutoMQ → Kafka) is easy:
- Kafka directly reads `.log` files from local disk
- If files exist, the broker auto-scans on startup → rebuilds indexes → starts serving
- **The filesystem is the sole SSOT**

Why reverse (Kafka → AutoMQ) is hard:
- AutoMQ does not directly scan the S3 bucket
- All data access must go through **KRaft `__cluster_metadata`**
- Even if an object exists in S3, if not registered in KRaft, **it doesn't exist**

```
Forward: Read S3 → Convert → Copy files → Kafka auto-recognizes ✓
Reverse: Convert → Write to S3 → Register in KRaft? → AutoMQ recognizes?
                                   ↑
                             This step is protected
```

### KRaft Records Required for Registration

For AutoMQ to recognize an object uploaded to S3, the following records must exist in KRaft:

| Record | Role |
|--------|------|
| `S3_OBJECT_RECORD (state=1)` | Register object in PREPARED state |
| `S3_OBJECT_RECORD (state=2)` | Transition object to COMMITTED state |
| `S3_STREAM_SET_OBJECT_RECORD` | Associate object with node |
| `RANGE_RECORD` | Update stream's offset range |

These records cannot be written via standard Kafka protocol — they can only be registered through **AutoMQ custom Controller API**.

### Attempt 1: PrepareS3Object (Success)

Requested objectId allocation via `PrepareS3Object` API (key=505) → **Success**.
This API is simple ID allocation, so epoch validation is lenient.

### Attempt 2: CommitStreamSetObject (Failure)

Attempted to register object-stream mapping via `CommitStreamSetObject` API (key=506) → **NODE_EPOCH_EXPIRED (510)**.

```
Request: nodeId=0, nodeEpoch=7, objectId=N, streamRanges=[...]
Response: errorCode=510 (NODE_EPOCH_EXPIRED)
```

Both `nodeEpoch=0` and `nodeEpoch=7` (the actual brokerEpoch confirmed from KRaft) returned the same error.

### Root Cause

AutoMQ Controller is designed to **only accept `CommitStreamSetObject` from its own brokers.**
`ControllerObjectManager.commitStreamSetObject()` is called through `ControllerRequestSender`,
which uses `NodeToControllerChannelManager` bound to a `BrokerServer` instance.

In other words, the Controller verifies not only the request's `nodeId + nodeEpoch` but also
**which channel (connection) the request came from.**
Even if an external client sends the same epoch over a TCP socket, it gets rejected because
it doesn't match the broker session managed internally by the Controller.

This is by design for security:
- Arbitrary external metadata injection would break cluster consistency
- Only the broker itself can commit its objects — isolation

### Current Status

Unresolved. Core barrier for reverse conversion.

### Alternative A: Access via INTERNAL Listener — Failed

Connected directly to the CONTROLLER listener (9093) from inside the container and tested all epoch values (0, 1, 7, 8, 9, 10, 100).

```
epoch=0   -> NODE_EPOCH_EXPIRED (510)
epoch=7   -> NODE_EPOCH_EXPIRED (510)  // brokerEpoch recorded in KRaft
epoch=100 -> NODE_EPOCH_EXPIRED (510)
```

Cause confirmed via bytecode analysis (`StreamControlManager.nodeEpochCheck`):

```java
NodeRuntimeMetadata meta = nodesMetadata.get(nodeId);
if (meta == null) return NODE_EPOCH_NOT_EXIST;  // 511
if (meta.getNodeEpoch() > requestEpoch) return NODE_EPOCH_EXPIRED;  // 510
```

The Controller compares the epoch from `NodeRuntimeMetadata` (runtime in-memory) with the request epoch.
This value changes dynamically when the broker sends heartbeat/fence, and may differ from the `brokerEpoch` in KRaft logs.
**There is no way to know this value externally, so breakthrough is impossible regardless of connection source (INTERNAL/EXTERNAL).**

### Alternative B: Fork AutoMQ Source — Not Recommended

A custom build that relaxes epoch validation. Technically possible but requires maintaining the fork on every AutoMQ version upgrade. Bypasses security validation, posing production risk.

### Alternative C: Producer API Retransmission — Success

Offset preservation is not possible, but message content/key/timestamp/headers are preserved.

Differentiation from MirrorMaker2:
- **No original cluster required**: Reads directly from .log files, so works even when the original Kafka is down
- **Zero load on original**: Sequential disk reads without consumer protocol
- **Speed**: Extract RecordBatch at file I/O speed → Bulk load with Producer batch tuning
- **Single CLI command**: No MM2 connector setup/management required

Implementation: `ProducerBasedImporter` — Extracts IR using `KafkaLogReader`, then unpacks individual Records via `MemoryRecords.readableRecords()` and sends them via `KafkaProducer.send()`.

**E2E verification passed**: `reverse-msg-1~5` from Kafka log file → identical messages consumed by AutoMQ consumer.

### Alternative D: Request External Import API from AutoMQ Team

The most correct long-term direction, but not feasible at this time.

---

## 20. Reverse Producer — lz4 Dependency Missing

**Problem:** `NoClassDefFoundError: net/jpountz/lz4/LZ4Factory` when setting `compression.type=lz4` in `ProducerBasedImporter`.

**Resolution:** Added `lz4-java:1.8.0` dependency.

**Lesson:** AutoMQ kafka-clients JAR does not include lz4. Separate dependency needed when using Producer compression.

---

## Summary Timeline

| Phase | Status | Key Issue |
|-------|--------|-----------|
| Phase 0: Project Setup | Complete | JAR extraction script |
| Phase 1: IR Definition | Complete | — |
| Phase 2: Kafka Reader | Complete | Double file read (#3) |
| Phase 3: Kafka Writer | Complete | — |
| Phase 4: Kafka Roundtrip | Complete | byte-for-byte verification |
| Phase 5: S3Stream Reader | Complete | WAL format reverse-engineering (#5, #6, #7) |
| Phase 6: S3Stream Writer | Complete | WAL format building |
| Phase 7: E2E Tests | Complete | — |
| Phase 8: CLI | Complete | — |
| KRaft Mapping | Complete | Binary encoding (#9), WAL instability (#8) |
| Compacted Object | Complete | Footer reverse-engineering (#12) |
| Forward True E2E | **Passed** | Permissions (#14), stream distinction (#13) |
| Reverse Controller API | **Failed** | NODE_EPOCH_EXPIRED (#19) — Controller internal security |
| Reverse Producer E2E | **Passed** | lz4 dependency (#20), offset re-numbering (by design) |

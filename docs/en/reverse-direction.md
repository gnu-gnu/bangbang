[한국어](../reverse-direction.md)

# Kafka → AutoMQ Reverse Direction Conversion Analysis

## Problem Definition

The AutoMQ → Kafka conversion has succeeded (True E2E verification complete).
However, for the reverse direction (Kafka → AutoMQ), **simply uploading data to S3 is not enough for AutoMQ to recognize it.**

## Why It Doesn't Work

### Kafka (Why the forward direction is easy)

```
Just copy the files:
  .log file → broker auto-scans on startup → auto-rebuilds indexes → starts serving
```

Kafka reads directly from the local disk filesystem.
If the files exist, it recognizes them; if indexes are missing or corrupted, it auto-rebuilds them.

### AutoMQ (Why the reverse direction is difficult)

```
Simply uploading data to S3 is not enough:
  S3 upload → ??? → broker recognition ✗
```

AutoMQ does not directly scan the S3 bucket.
All data access goes through the **KRaft metadata registry:**

```
Consumer request
    │
    ▼
KRaft: "This topic-partition is streamId N"
    │
    ▼
KRaft: "Data for streamId N is in objectId M"
    │
    ▼
KRaft: "The S3 key for objectId M is XXXX"
    │
    ▼
Download XXXX from S3 → RecordBatch → Deliver to consumer
```

If data uploaded to S3 is not registered in KRaft, from AutoMQ's perspective that data **does not exist.**

## KRaft Records That Need to Be Registered

To inject Kafka log segments into AutoMQ, the following KRaft records must be created **in the correct order:**

### Step 1: Stream Creation (skip if the topic already exists)

```
TOPIC_RECORD            → Register topic (unnecessary if already exists)
PARTITION_RECORD        → Register partition
ASSIGNED_STREAM_ID_RECORD → Allocate new streamId
S3_STREAM_RECORD        → Create stream (streamState=0 → 1)
RANGE_RECORD            → Initialize stream offset range
```

### Step 2: S3 Object Registration

```
ASSIGNED_S3_OBJECT_ID_RECORD → Allocate new objectId
S3_OBJECT_RECORD (state=1)   → Create object (PREPARED)
S3_OBJECT_RECORD (state=2)   → Commit object (COMMITTED, with size)
```

### Step 3: Object-Stream Association

```
S3_STREAM_SET_OBJECT_RECORD  → Associate objectId with nodeId (for StreamSetObject)
or
S3_STREAM_OBJECT_RECORD      → Associate objectId with streamId/offset range (for StreamObject)
```

### Step 4: Stream Range Update

```
RANGE_RECORD                 → Update stream's endOffset
```

## Implementation Approach Analysis

### Approach A: Direct AutoMQ Custom Protocol Call

AutoMQ extends the Kafka protocol with custom APIs for S3-related operations.
These APIs are handled by `ElasticControllerApis` and called through Kafka's `NodeToControllerChannelManager`.

**Available APIs:**

| API | Purpose | Request/Response Classes |
|-----|---------|----------------------|
| `CreateStreams` | Create new streams | `CreateStreamsRequestData` |
| `OpenStreams` | Open stream (state → OPENED) | `OpenStreamsRequestData` |
| `PrepareS3Object` | Pre-allocate objectId | `PrepareS3ObjectRequestData` |
| `CommitStreamSetObject` | Commit StreamSetObject | `CommitStreamSetObjectRequestData` |
| `CommitStreamObject` | Commit StreamObject | `CommitStreamObjectRequest` |
| `CloseStreams` | Close streams | `CloseStreamsRequestData` |

**Call sequence:**

```
1. PrepareS3Object(preparedCount=1, timeToLiveInMs=3600000)
   → Obtain objectId from response

2. Upload object to S3 (with objectId-based key)

3. CommitStreamSetObject(
     nodeId, nodeEpoch, objectId, orderId, objectSize,
     objectStreamRanges: [
       { streamId, epoch, startOffset, endOffset, size }
     ],
     streamObjects: [],
     compactedObjectIds: []
   )
   → Batch-register records in KRaft
```

**Advantages:**
- Safest approach as it uses AutoMQ's official path
- No need to deal with KRaft record formats directly

**Challenges:**
- `ControllerRequestSender` requires a `BrokerServer` instance → cannot call directly from external code
- Need to know the custom API keys for the Kafka protocol
- Must connect to the AutoMQ broker and send requests at the Kafka protocol level

**Implementation direction:**
AutoMQ's `kafka-clients` JAR contains custom Request/Response classes,
so you can extend Kafka's `AdminClient` or send requests directly via the low-level `NetworkClient`.

```java
// Classes provided by AutoMQ kafka-clients JAR
import org.apache.kafka.common.requests.s3.PrepareS3ObjectRequest;
import org.apache.kafka.common.requests.s3.CommitStreamSetObjectRequest;
import org.apache.kafka.common.message.PrepareS3ObjectRequestData;
import org.apache.kafka.common.message.CommitStreamSetObjectRequestData;
```

### Approach B: Direct KRaft Record Injection

Write binary records directly to the `__cluster_metadata` topic.

**Advantages:**
- Possible even when the broker is down (offline conversion)

**Challenges:**
- KRaft records are encoded in Kafka binary protocol (not JSON)
- Record format may change between AutoMQ versions
- Must manually manage KRaft epoch and offset
- **Most fragile approach** — incorrect injection can break the cluster

### Approach C: Direct Use of AutoMQ Internal Classes

Directly instantiate and use `ControllerStreamManager` and `ControllerObjectManager`.

**Call flow:**

```java
// 1. Create stream with StreamManager
StreamManager streamManager = new ControllerStreamManager(...);
long streamId = streamManager.createStream(tags).get();
streamManager.openStream(streamId, epoch, tags).get();

// 2. Register object with ObjectManager
ObjectManager objectManager = new ControllerObjectManager(...);
long objectId = objectManager.prepareObject(1, ttl).get();

// 3. Upload to S3
s3Client.putObject(...);

// 4. Commit
CommitStreamSetObjectRequest req = new CommitStreamSetObjectRequest();
req.setObjectId(objectId);
req.setObjectSize(size);
req.addStreamRange(new ObjectStreamRange(streamId, epoch, startOffset, endOffset, size));
objectManager.commitStreamSetObject(req).get();
```

**Advantages:**
- Uses AutoMQ's proven logic as-is
- No need to deal with KRaft protocol directly

**Challenges:**
- Creating `ControllerStreamManager` requires `ControllerRequestSender`
- Creating `ControllerRequestSender` requires `BrokerServer`
- Ultimately reduces to the same problem as Approach A — only works inside an AutoMQ broker process

## Feasibility Assessment

| Approach | Implementation Difficulty | Stability | Offline Capable | Recommendation |
|----------|--------------------------|-----------|-----------------|----------------|
| **A: Custom Protocol** | Medium | High | No (broker required) | **Recommended** |
| B: Direct KRaft Injection | High | Low | Yes | Not recommended |
| C: Internal Classes | Medium | Medium | No | Second choice |

## Approach A Detailed Design

### API Key Verification

AutoMQ custom APIs use extended API keys beyond Kafka's standard API key range.

```java
// Needs to be verified from the AutoMQ kafka-clients JAR:
PrepareS3ObjectRequestData data = new PrepareS3ObjectRequestData();
short apiKey = data.apiKey();  // Custom API key assigned by AutoMQ
```

### Required Dependencies

```xml
<!-- AutoMQ's kafka-clients JAR (includes custom APIs) -->
<dependency>
    <groupId>com.automq</groupId>
    <artifactId>kafka-clients</artifactId>
    <version>3.9.0-automq1.5.5</version>
</dependency>
```

This is not the standard Maven Central `kafka-clients:3.9.0`, but the JAR extracted from the AutoMQ Docker image.

### Implementation Steps

```
1. Extract AutoMQ kafka-clients JAR → Install in local Maven
2. Verify custom API keys (PrepareS3Object, CommitStreamSetObject, etc.)
3. Send direct requests to AutoMQ controller via Kafka NetworkClient
4. Full flow:
   a. PrepareS3Object → Obtain objectId
   b. IR → Build S3 object → Upload to S3
   c. CommitStreamSetObject → Register metadata in KRaft
   d. Verify with AutoMQ consumer
```

### Alternative: Kafka MirrorMaker Approach

If the above method is too complex, a workaround:

```
Kafka consumer → Read messages → AutoMQ producer → Write messages
```

This approach works reliably as it only uses Kafka's standard protocol,
but it is **message-level retransmission, not log segment-level zero-copy conversion.**
Offsets are not preserved, and metadata (producer ID, epoch, etc.) may be lost.

## Conclusion

The core barrier for reverse (Kafka → AutoMQ) conversion is **KRaft metadata registration.**
AutoMQ custom protocol (Approach A) is the most realistic path,
requiring the use of custom Request classes provided by AutoMQ's `kafka-clients` JAR.

The biggest risk in implementation is **the stability and lack of documentation for AutoMQ custom APIs.**
API keys, request formats, and error handling can only be verified from AutoMQ source code.

---

# Kafka → AutoMQ Reverse Conversion: Alternative Assessment

## Background

The AutoMQ → Kafka direction has passed True E2E verification (S3 → Kafka log → consumer consume success).
The reverse direction has the problem that **simply uploading data to S3 is not enough for the AutoMQ broker to recognize it.**
This is because AutoMQ only accesses S3 data through the KRaft metadata registry.

This document analyzes and evaluates three alternatives for implementing the reverse direction using the same criteria.

---

## Alternative Summary

### Alternative 1: Custom Importer (Using Controller Commit Path)

Read RecordBatches from Kafka segments, repackage them in AutoMQ object format,
and register the stream/object relationship in KRaft through AutoMQ Controller API
(`PrepareS3Object` → `CommitStreamSetObject`) so AutoMQ recognizes them as "its own data."

### Alternative 2: Producer API Retransmission

Parse Kafka segment files, extract individual messages, and send them to the AutoMQ broker
via Kafka Producer API. Since it goes through AutoMQ's official write path
(Produce → WAL → Compaction → S3), the broker handles KRaft metadata registration automatically.

### Alternative 3: S3 + Direct KRaft Injection

Convert RecordBatches to AutoMQ object binary (DataBlock + IndexBlock + Footer),
upload directly to S3, and directly write binary records to the KRaft `__cluster_metadata` topic
to manually complete the metadata.

---

## Entry Points in AutoMQ's Write Path

```
Kafka Log Segment
      │
   RecordBatch extraction
      │
      ├─ Alt 2 ──→ Producer API ──→ Broker ──→ WAL ──→ Compaction ──→ S3 + KRaft
      │              (outermost)       Goes through the entire standard path
      │
      ├─ Alt 1 ──→ S3 upload + Controller commit API ──→ S3 + KRaft
      │              (middle entry)    Skips WAL/Compaction, uses only commit path
      │
      └─ Alt 3 ──→ S3 upload + Direct KRaft write
                     (innermost)       Everything is manual
```

The deeper the entry point, the better the performance, but the more you must guarantee yourself, and the higher the risk.

---

## Comparative Evaluation

### Data Fidelity

| Criterion | Alt 1 | Alt 2 | Alt 3 |
|-----------|-------|-------|-------|
| Offset preservation | O (original RecordBatch maintained) | **X** (re-numbered from 0) | O |
| Producer ID/Epoch preservation | O | X (new producer) | O |
| Transaction marker preservation | O | Partial | Possible but extremely difficult |
| Consumer offset continuity | O | X (timestamp reset needed) | O |
| Message compression preservation | O (RecordBatch as-is) | X (decompressed then recompressed) | O |
| KRaft metadata consistency | High (guaranteed by commit API) | **Perfect** (broker handles it) | Low (must guarantee manually) |

### Implementation and Operations

| Criterion | Alt 1 | Alt 2 | Alt 3 |
|-----------|-------|-------|-------|
| Implementation difficulty | Medium | **Low** | Extremely high |
| Estimated implementation time | 1-2 weeks | 2-3 days | 3-4 weeks |
| AutoMQ version dependency | Medium (modify on API change) | **None** (standard protocol) | Extremely high (internal format dependent) |
| Operational risk | Medium | **Low** | Extremely high (cluster corruption possible) |
| Offline conversion | Not possible (broker required) | Not possible (broker required) | Possible |
| Debugging ease | Medium | High | Low |

### Performance (For Large-Scale Migration)

| Criterion | Alt 1 | Alt 2 | Alt 3 |
|-----------|-------|-------|-------|
| Network usage | Low (direct to S3) | High (through broker) | **Lowest** (direct to S3) |
| Broker load | Low (commit only) | High (full write path) | **None** |
| Suitability for large volumes (TB) | High | Medium (improvable with tuning) | Highest |
| Processing speed | Fast | Medium | Fastest |

---

## Detailed Evaluation by Alternative

### Alternative 1: Custom Importer

**Core idea:** Reproduce the same process externally that AutoMQ uses after compaction.

**Implementation path:**
```
1. Kafka log → RecordBatch extraction (using existing BangBang Reader)
2. RecordBatch → StreamSetObject binary build (extending existing WalObjectBuilder)
3. PrepareS3Object API call → Obtain objectId
4. Upload with objectId-based S3 key
5. CommitStreamSetObject API call → Register metadata in KRaft
```

**Distance from BangBang's current state:**
- Steps 1, 2: **Complete** (KafkaLogReader, WalObjectBuilder)
- Steps 3, 4, 5: **Not implemented** (requires custom API calls from AutoMQ kafka-clients JAR)

**Risks:**
- API keys and error codes for AutoMQ custom APIs are not documented
- Must construct requests at the `NetworkClient` level directly
- However, the commit API is called thousands of times per compaction inside AutoMQ,
  so the API itself is sufficiently stable

**Suitable scenarios:**
- Data restoration, historical archive migration
- When offset preservation is mandatory
- BangBang's original purpose as a "bidirectional converter"

### Alternative 2: Producer API Retransmission

**Core idea:** Run AutoMQ's write path from beginning to end normally.

**Implementation path:**
```
1. Kafka log → RecordBatch → Extract individual Records (including decompression)
2. Map each Record's key, value, headers, timestamp to ProducerRecord
3. KafkaProducer.send() → AutoMQ broker
4. Broker handles WAL → Compaction → S3 + KRaft entirely
```

**The biggest issue: Offset re-numbering**

This is not just a matter of "numbers being different" — it has significant operational implications:
- Consumer group committed offsets are invalidated
- Transaction boundaries break (mismatch with original txn marker offsets)
- Offset gaps from deleted records in compacted topics disappear, changing the offset scheme itself
- Even if `__consumer_offsets` topic is migrated, continuity is impossible without an offset mapping table

**Easy-to-overlook issue: Decompression/recompression**

Records inside a RecordBatch may be compressed with snappy, lz4, zstd, etc.
To send via Producer API, individual Records must be extracted, requiring decompression.
The AutoMQ broker then recompresses. The result is byte-level divergence from the original.

**Suitable scenarios:**
- Service migration (live switchover)
- When only message content needs to be transferred and consumers accept timestamp reset
- When quick implementation is needed

### Alternative 3: S3 + Direct KRaft Injection

**Core idea:** Completely bypass AutoMQ and manually construct storage and metadata.

**Critical difference from Alternative 1:**

```
Alt 1: S3 upload → Controller API call → AutoMQ registers in KRaft
Alt 3: S3 upload → Direct binary write to KRaft __cluster_metadata
```

Alternative 1 delegates KRaft writing to AutoMQ, while Alternative 3 does it directly.

**Why it's dangerous:**

KRaft `__cluster_metadata` is not a regular Kafka topic — it's a **consensus protocol (Raft) log.**

```
- Records are binary-encoded (not JSON)
- epoch, offset, leader election state are embedded in the records
- A single incorrect record can render the entire cluster unrecoverable
- If the record schema changes on AutoMQ version upgrade, full reimplementation is needed
```

Since Alternative 1 can achieve the same result via the commit API, there is no reason to directly touch KRaft.
The only advantage of Alternative 3 is **offline conversion** (when the broker is down),
and scenarios where this is actually needed are extremely rare.

**Suitable scenarios:**
- Fallback when Alternative 1 is technically impossible
- When an AutoMQ cluster is being built completely fresh (no existing metadata)

---

## Decision Matrix

5-point scale, higher is better.

| Criterion (Weight) | Alt 1 | Alt 2 | Alt 3 |
|--------------------|-------|-------|-------|
| Data fidelity (30%) | 5 | 2 | 5 |
| Implementation ease (25%) | 3 | 5 | 1 |
| Operational safety (25%) | 4 | 5 | 1 |
| Performance (10%) | 4 | 3 | 5 |
| Maintainability (10%) | 3 | 5 | 1 |
| **Weighted total** | **3.85** | **3.80** | **2.40** |

Alternatives 1 and 2 are very close, and the choice depends on the **objective.**

---

## Conclusion

### Recommendation by Project Objective

```
If the objective is to build a "bidirectional converter" → Alternative 1
  - Aligns with BangBang's original goal
  - Only needs API call additions on top of existing code (Reader, Builder, KRaft parser)
  - Preserves offsets/producer state/transactions

If the objective is to "migrate a service from Kafka to AutoMQ" → Alternative 2
  - Fastest and safest to implement
  - Only requires accepting offset reset as an operational procedure
  - Essentially the same approach as MM2, but reads directly from segment files
    so it works even when the original Kafka cluster is down

Alternative 3 is not recommended
  - No additional benefits over Alternative 1, only maximized risk
  - Consider as fallback only if Alternative 1 technically fails
```

### BangBang Next Steps

Remaining implementation if proceeding with Alternative 1:

```
1. Install AutoMQ kafka-clients JAR in local Maven (extend install-automq-deps.sh)
2. Verify custom API keys (PrepareS3ObjectRequestData.apiKey())
3. Implement NetworkClient-based API calls
   - PrepareS3Object → Obtain objectId
   - S3 upload (using existing S3StreamWriter)
   - CommitStreamSetObject → Register in KRaft
4. E2E verification: Kafka publish → Convert → AutoMQ consume
```

Remaining implementation if proceeding with Alternative 2:

```
1. Extract RecordBatch with KafkaLogReader (existing code)
2. Iterate individual Records from RecordBatch (decompression)
3. Send to AutoMQ with KafkaProducer
4. E2E verification: Kafka log → Producer → AutoMQ consume
```

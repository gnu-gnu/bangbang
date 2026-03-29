# BangBang 트러블슈팅 기록

프로젝트 진행 중 만난 문제들을 시간순으로 기록한다.

---

## 1. 언어 선택

**문제:** ARCHITECTURE.md에서 Rust를 제안했으나, S3Stream 오브젝트 포맷에 공식 spec이 없어 역분석 비용이 큼.

**대안:**
- Rust: 성능 최고, 하지만 S3Stream 포맷 전부 재구현 필요
- Go: sarama 등 일부 활용 가능, 하지만 역시 재구현 필요
- Java/Kotlin: AutoMQ의 s3stream JAR을 직접 dependency로 사용 가능

**결정:** Java. AutoMQ가 Java 프로젝트이므로 `s3stream-3.9.0.jar`, `kafka_2.13-3.9.0.jar`을 그대로 가져다 쓸 수 있어 역분석 비용이 0에 가까움. 사용자가 Java에 익숙한 것도 이유.

**결과:** Maven Central에 없는 JAR을 Docker 이미지에서 추출하여 로컬 Maven에 설치하는 스크립트로 해결.

---

## 2. AutoMQ JAR의 transitive 의존성 누락

**문제:** `s3stream-3.9.0.jar`이 `commons-lang3`, `netty-buffer` 등에 의존하는데, 로컬 install 시 transitive 의존성이 포함되지 않음.

**증상:** `NoClassDefFoundError: org/apache/commons/lang3/StringUtils`

**해결:** `bangbang-s3stream/pom.xml`에 `commons-lang3`, `netty-buffer`를 명시적 의존성으로 추가.

**교훈:** Docker에서 추출한 JAR은 POM 없이 설치되므로 transitive 의존성을 수동으로 파악해야 함.

---

## 3. Kafka Log Reader — 파일 이중 읽기 + ByteBuffer.clear() 버그

**문제:** `SegmentFileReader.readLogFile()`에서 `.log` 파일을 FileChannel로 한 번, FileRecords.open()으로 한 번 — 총 두 번 읽음. 또한 루프 안에서 `wholeFile.clear()`를 호출하여 다음 반복의 position/limit이 우연히 맞는 불안정한 코드.

**발견:** 코드 리뷰에서 발견.

**해결:** `ByteBuffer.slice(position, size)`로 zero-copy 슬라이스. `clear()` 제거. FileRecords는 batch 메타데이터 파싱에만 사용.

---

## 4. Index 파일 (0,0) 엔트리 오파싱

**문제:** Kafka의 `.index` 파일은 pre-allocated(10MB)되어 0으로 채워짐. 첫 엔트리가 `(0,0)`이면 빈 index인데, 코드가 `entries.isEmpty()` 조건으로 첫 `(0,0)`을 포함시킴.

**해결:** `(0,0)`이면 무조건 break하도록 변경.

---

## 5. WAL 오브젝트 파싱 — magic code mismatch

**문제:** 첫 시도에서 WAL 오브젝트를 s3stream의 `DataBlockGroup`으로 직접 파싱하려 함.

**증상:** `[FATAL] magic code mismatch, data is corrupted, expected 90, actual -19`

**원인:** WAL 오브젝트는 `DataBlockGroup` 포맷이 아니라 자체 WAL 포맷 (WALObjectHeader + RecordHeader + StreamRecordBatch).

**해결:** hexdump로 실제 바이너리 구조 분석 후 WAL 전용 파서(`WalObjectParser`) 구현.

---

## 6. WAL Header V0/V1 판별

**문제:** WAL 오브젝트가 40바이트(V0)인지 48바이트(V1)인지 구분 필요. 둘 다 같은 magic(`0xEDCBA987`) 사용.

**증상:** V0(40바이트)로 파싱하면 첫 레코드 위치를 잘못 잡아 0 batches 추출.

**해결:** offset 40에서 `RecordHeader magic (0x87654321)`이 있으면 V0, 아니면 V1(trimOffset 필드 추가). hexdump로 `0xFFFFFFFFFFFFFFFF`(trimOffset=-1)이 V1 표지임을 확인.

---

## 7. StreamRecordBatch payload와 메타데이터 혼동

**문제:** WAL에 저장된 StreamRecordBatch의 payload가 Kafka RecordBatch일 수도 있고 AutoMQ 메타데이터(JSON)일 수도 있음. payloadLen > 57이면 데이터로 간주했는데, **LOG 메타데이터 레코드의 payloadLen이 206으로 57보다 큼**.

**증상:** 메타데이터 JSON을 Kafka RecordBatch로 파싱 시도 → 잘못된 offset/timestamp 값.

**해결:** payload의 offset 16에 Kafka RecordBatch v2 magic byte(`0x02`)가 있는지 검증하는 조건 추가.

---

## 8. WAL 메타데이터의 불안정성 — compaction 후 삭제

**문제:** WAL에 저장된 `LOG` 메타데이터(streamMap)로 stream→topic 매핑을 추출하려 했으나, AutoMQ가 10분마다 compaction 후 WAL을 정리(trim)하여 초기 메타데이터 WAL이 사라짐.

**증상:** `WalMetadataExtractorTest`에서 0 mappings. 실제로 S3에 초기 WAL 오브젝트(`wal/0-101`, `wal/101-457`)가 더 이상 존재하지 않음.

**교훈:** WAL은 write buffer일 뿐, SSOT가 아님.

**결정:** WAL 메타데이터 기반 접근을 포기하고 KRaft `__cluster_metadata`를 SSOT로 전환.

---

## 9. KRaft metadata 로그 — 바이너리 인코딩

**문제:** KRaft `__cluster_metadata` 로그를 `FileRecords`로 읽어서 JSON으로 파싱하려 했으나, value가 JSON이 아니라 Kafka 바이너리 프로토콜로 인코딩됨.

**증상:** 모든 레코드에서 `"type"` 패턴을 찾지 못함. topics/streams 0개.

**해결:** `kafka-dump-log --cluster-metadata-decoder` 명령의 JSON 출력을 파싱하는 방식으로 전환. `docker exec`로 AutoMQ 컨테이너 안에서 실행.

**단점:** 컨테이너 실행 필요, 대용량 로그에서 느릴 수 있음. 추후 바이너리 직접 파싱으로 개선 가능.

---

## 10. S3_STREAM_RECORD의 tag parsing — NumberFormatException

**문제:** `S3_STREAM_RECORD`의 tags에서 `{"key":"1","value":"..."}` 패턴으로 partitionId를 추출하는데, 일부 레코드에서 value가 숫자가 아닌 값("d" 등).

**증상:** `NumberFormatException: For input string: "d"`

**원인:** 특정 stream의 tags에 파티션 ID가 아닌 다른 식별자가 들어가는 경우 존재.

**해결:** `try-catch`로 감싸서 숫자가 아닌 경우 skip. 실제 데이터 stream의 tags는 항상 숫자.

---

## 11. Compacted object가 S3에 없음 (초기)

**문제:** S3에 WAL 오브젝트만 있고 compacted object(StreamSetObject)가 없어서, 정방향 변환에서 `test-topic`/`convert-test` 데이터를 찾지 못함.

**원인:** 테스트 데이터가 적어 compaction 임계치(`s3.wal.upload.threshold`=500MB)에 도달하지 않음. 시간이 지나야(`s3.stream.set.object.compaction.interval.minutes`=10분) compaction 트리거.

**해결:** 시간이 지난 후 compacted object 2개가 생성됨. `CompactedObjectParser`를 구현하여 `ObjectReader.BasicObjectInfo.parse()` + `DataBlockGroup`으로 파싱.

---

## 12. Compacted object Footer 구조 분석

**문제:** `DataBlockGroup`으로 compacted object 전체를 직접 파싱하면 실패. Footer에서 IndexBlock 위치를 먼저 읽어야 함.

**해결:** hexdump + `BasicObjectInfo.parse()` 바이트코드 분석으로 Footer 구조 확인:
```
Footer (last 48 bytes): dataBlockSize(8) + indexBlockSize(4) + reserved(28) + magic(8)
magic = 0x88E241B785F4CFF7
```
`BasicObjectInfo.parse()`로 IndexBlock을 파싱한 뒤 각 DataBlockIndex의 startPosition/size로 DataBlock을 슬라이스하여 `DataBlockGroup`으로 읽는 방식.

---

## 13. Stream → Topic 매핑에서 metadata/data/time 구분

**문제:** AutoMQ는 파티션당 3개 stream을 할당 (metadata, log, time). `S3_STREAM_RECORD`의 tags가 세 스트림 모두 동일한 topicId + partitionId를 가져서, `getStreamToTopicMapping()`이 세 스트림을 모두 같은 topic/partition으로 매핑.

**증상:** 정방향 변환에서 metadata stream의 데이터를 data stream으로 오인. 역방향에서 metadata stream에 데이터를 commit하여 consume 불가.

**해결:** 세 스트림의 ID가 연속으로 할당되므로 `(metadata=N, log=N+1, time=N+2)` 패턴. 정렬 후 두 번째(N+1)를 data stream으로 선택.

**향후 개선:** `KVRECORD`에 metadata streamId가 기록되어 있으므로 이를 파싱하면 정확한 구분 가능.

---

## 14. True E2E (정방향) — Kafka 파일 퍼미션 문제

**문제:** 변환된 `.log` 파일을 `docker cp`로 Kafka 컨테이너에 복사 후 재시작하면 `AccessDeniedException`.

**증상:** `Shutdown broker because all log dirs have failed`

**원인:** `docker cp`가 호스트 UID로 파일을 복사하여 컨테이너 내부 프로세스가 읽지 못함.

**해결:** 복사 전에 `chmod -R a+rw`로 퍼미션 열기.

**결과:** True E2E 통과 — AutoMQ에서 publish한 메시지를 S3에서 읽어 Kafka log로 변환 후 Kafka consumer가 동일한 메시지를 consume.

---

## 15. kafka-clients JAR 충돌

**문제:** `bangbang-kafka`가 Apache `kafka-clients:3.9.0`을, `bangbang-s3stream`이 AutoMQ `kafka-clients:3.9.0-automq1.5.5`를 의존. `bangbang-cli`에서 둘이 합쳐질 때 Apache 버전이 로드되어 AutoMQ 전용 `ApiKeys.PREPARE_S3_OBJECT` 필드가 없음.

**증상:** `NoSuchFieldError: Class org.apache.kafka.common.protocol.ApiKeys does not have member field 'PREPARE_S3_OBJECT'`

**해결:** `bangbang-kafka`의 의존성도 AutoMQ `kafka-clients`로 통일. AutoMQ 버전은 Apache 호환 상위 집합이므로 기존 코드 변경 불필요.

---

## 16. AutoMQ Controller API — 브로커 리스너 vs 컨트롤러 리스너

**문제:** `PrepareS3Object` 요청을 AutoMQ EXTERNAL 리스너(19092)로 보냈으나 `No handler for request api key PREPARE_S3_OBJECT` 에러.

**원인:** AutoMQ 커스텀 S3 API는 **CONTROLLER 리스너(9093)**에서만 처리됨.

**해결:** docker-compose에 `19093:9093` 포트 매핑 추가. `AutoMQControllerClient`에 `controllerPort` 파라미터 추가.

---

## 17. Kafka 프로토콜 직렬화 — 수동 vs serializeWithHeader

**문제:** 첫 시도에서 Kafka 요청 프레임을 수동으로 구성(apiKey + apiVersion + correlationId + clientId + body). 서버가 `EOFException`으로 연결 끊김.

**원인:** Request Header v2에 tagged fields, flexible version 마킹 등 추가 필드가 있어 수동 구성이 불완전.

**해결:** `AbstractRequest.serializeWithHeader(RequestHeader)`를 사용하여 올바른 프레임 생성.

---

## 18. Response Header v1 — tagged fields 바이트 스킵

**문제:** `PrepareS3Object` 응답에서 errorCode=255 파싱. response의 correlationId(4) 뒤에 tagged fields varint(1바이트)가 있어 body 시작이 1바이트 밀림.

**해결:** Response Header v1 (flexible version)에서는 항상 5바이트(correlationId 4 + tagged fields varint 1) 스킵.

---

## 19. 역방향 변환의 근본적 장벽 — KRaft 메타데이터 등록

### 배경: 왜 역방향이 정방향보다 어려운가

정방향(AutoMQ → Kafka)이 쉬운 이유:
- Kafka는 로컬 디스크의 `.log` 파일을 직접 읽음
- 파일만 존재하면 브로커가 시작 시 자동 스캔 → 인덱스 재구축 → 서빙
- **파일 시스템이 유일한 SSOT**

역방향(Kafka → AutoMQ)이 어려운 이유:
- AutoMQ는 S3 버킷을 직접 스캔하지 않음
- 모든 데이터 접근이 **KRaft `__cluster_metadata`를 거쳐야** 함
- S3에 오브젝트가 있어도 KRaft에 등록되지 않으면 **존재하지 않는 것**

```
정방향: S3 읽기 → 변환 → 파일 복사 → Kafka가 자동 인식 ✓
역방향: 변환 → S3 쓰기 → KRaft 등록? → AutoMQ가 인식?
                          ↑
                    이 단계가 보호됨
```

### KRaft에 등록이 필요한 레코드

S3에 오브젝트를 올린 후 AutoMQ가 인식하려면 다음 레코드가 KRaft에 있어야 함:

| 레코드 | 역할 |
|--------|------|
| `S3_OBJECT_RECORD (state=1)` | 오브젝트 PREPARED 상태 등록 |
| `S3_OBJECT_RECORD (state=2)` | 오브젝트 COMMITTED 상태 전환 |
| `S3_STREAM_SET_OBJECT_RECORD` | 오브젝트-노드 연결 |
| `RANGE_RECORD` | 스트림의 offset 범위 업데이트 |

이 레코드들은 일반 Kafka 프로토콜로 쓸 수 없고, **AutoMQ 커스텀 Controller API**를 통해서만 등록됨.

### 시도 1: PrepareS3Object (성공)

`PrepareS3Object` API(key=505)로 objectId 할당 요청 → **성공**.
이 API는 단순 ID 할당이라 epoch 검증이 느슨함.

### 시도 2: CommitStreamSetObject (실패)

`CommitStreamSetObject` API(key=506)로 오브젝트-스트림 매핑 등록 → **NODE_EPOCH_EXPIRED (510)**.

```
요청: nodeId=0, nodeEpoch=7, objectId=N, streamRanges=[...]
응답: errorCode=510 (NODE_EPOCH_EXPIRED)
```

`nodeEpoch=0`과 `nodeEpoch=7` (KRaft에서 확인한 실제 brokerEpoch) 모두 동일한 에러.

### 근본 원인

AutoMQ Controller는 `CommitStreamSetObject`를 **자기 broker에서 온 요청만** 수락하도록 설계됨.
`ControllerObjectManager.commitStreamSetObject()`는 `ControllerRequestSender`를 통해 호출되는데,
이 sender는 `BrokerServer` 인스턴스에 바인딩된 `NodeToControllerChannelManager`를 사용함.

즉, Controller는 요청의 `nodeId + nodeEpoch`뿐 아니라 **요청이 어떤 채널(connection)에서 왔는지**도 검증함.
외부 클라이언트가 TCP 소켓으로 동일한 epoch을 보내도, Controller 내부에서 관리하는
broker session과 매칭되지 않으므로 거부됨.

이건 보안상 의도된 설계:
- 외부에서 메타데이터를 임의로 주입하면 클러스터 정합성이 깨짐
- broker만 자기 오브젝트를 commit할 수 있도록 격리

### 현재 상태

미해결. 역방향 변환의 핵심 장벽.

### 대안 A: INTERNAL 리스너로 접근 — 실패

컨테이너 내부에서 CONTROLLER 리스너(9093)에 직접 접속하여 모든 epoch 값(0, 1, 7, 8, 9, 10, 100)으로 테스트.

```
epoch=0   -> NODE_EPOCH_EXPIRED (510)
epoch=7   -> NODE_EPOCH_EXPIRED (510)  // KRaft에 기록된 brokerEpoch
epoch=100 -> NODE_EPOCH_EXPIRED (510)
```

바이트코드 분석(`StreamControlManager.nodeEpochCheck`)으로 원인 확인:

```java
NodeRuntimeMetadata meta = nodesMetadata.get(nodeId);
if (meta == null) return NODE_EPOCH_NOT_EXIST;  // 511
if (meta.getNodeEpoch() > requestEpoch) return NODE_EPOCH_EXPIRED;  // 510
```

Controller는 `NodeRuntimeMetadata`(런타임 내부 메모리)의 epoch과 요청 epoch을 비교.
이 값은 broker가 heartbeat/fence 시 동적으로 변경되며, KRaft 로그의 `brokerEpoch`과 다를 수 있음.
**외부에서 이 값을 알 방법이 없으므로 연결 소스(INTERNAL/EXTERNAL)와 무관하게 돌파 불가능.**

### 대안 B: AutoMQ 소스 포크 — 비권장

epoch 검증을 완화하는 커스텀 빌드. 기술적으로는 가능하나 AutoMQ 버전 업그레이드마다 포크 유지보수 필요. 보안 검증 우회이므로 프로덕션 위험.

### 대안 C: Producer API 재전송 — 성공

offset 보존은 불가하지만, 메시지 내용/키/타임스탬프/헤더는 보존됨.

MirrorMaker2와의 차별점:
- **원본 클러스터 불필요**: .log 파일에서 직접 읽으므로 원본 Kafka가 꺼져있어도 동작
- **원본 부하 0**: consumer 프로토콜 없이 디스크 순차 읽기
- **속도**: 파일 I/O 속도로 RecordBatch 추출 → Producer batch 튜닝으로 벌크 적재
- **CLI 한 줄**: MM2의 connector 설정/관리 불필요

구현: `ProducerBasedImporter` — `KafkaLogReader`로 IR 추출 후 `MemoryRecords.readableRecords()`로 개별 Record를 풀어 `KafkaProducer.send()`로 전송.

**E2E 검증 통과**: Kafka log file의 `reverse-msg-1~5` → AutoMQ consumer에서 동일한 메시지 consume 확인.

### 대안 D: AutoMQ 팀에 외부 import API 요청

장기적으로 가장 올바른 방향이지만 현재 시점에서는 불가.

---

## 20. 역방향 Producer — lz4 의존성 누락

**문제:** `ProducerBasedImporter`에서 `compression.type=lz4` 설정 시 `NoClassDefFoundError: net/jpountz/lz4/LZ4Factory`.

**해결:** `lz4-java:1.8.0` 의존성 추가.

**교훈:** AutoMQ kafka-clients JAR에 lz4가 포함되어 있지 않음. Producer 압축 사용 시 별도 의존성 필요.

---

## 요약 타임라인

| 단계 | 상태 | 핵심 문제 |
|------|------|----------|
| Phase 0: 프로젝트 셋업 | 완료 | JAR 추출 스크립트 |
| Phase 1: IR 정의 | 완료 | — |
| Phase 2: Kafka Reader | 완료 | 파일 이중 읽기 (#3) |
| Phase 3: Kafka Writer | 완료 | — |
| Phase 4: Kafka Roundtrip | 완료 | byte-for-byte 검증 |
| Phase 5: S3Stream Reader | 완료 | WAL 포맷 역분석 (#5, #6, #7) |
| Phase 6: S3Stream Writer | 완료 | WAL 포맷 빌드 |
| Phase 7: E2E 테스트 | 완료 | — |
| Phase 8: CLI | 완료 | — |
| KRaft 매핑 | 완료 | 바이너리 인코딩 (#9), WAL 불안정 (#8) |
| Compacted object | 완료 | Footer 역분석 (#12) |
| 정방향 True E2E | **통과** | 퍼미션 (#14), stream 구분 (#13) |
| 역방향 Controller API | **실패** | NODE_EPOCH_EXPIRED (#19) — Controller 내부 보안 |
| 역방향 Producer E2E | **통과** | lz4 의존성 (#20), offset 재채번 (설계상 한계) |

# Kafka → AutoMQ 역방향 변환 분석

## 문제 정의

AutoMQ → Kafka 변환은 성공했다 (True E2E 검증 완료).
하지만 역방향 (Kafka → AutoMQ)은 **S3에 데이터를 올리는 것만으로는 AutoMQ가 인식하지 못한다.**

## 왜 안 되는가

### Kafka (정방향이 쉬운 이유)

```
파일 복사만 하면 됨:
  .log 파일 → 브로커가 시작 시 자동 스캔 → 인덱스 자동 재구축 → 서빙 시작
```

Kafka는 로컬 디스크의 파일 시스템을 직접 읽는다.
파일이 존재하면 인식하고, 인덱스가 없거나 깨졌으면 자동 재구축한다.

### AutoMQ (역방향이 어려운 이유)

```
S3에 데이터 올리기만 하면 안 됨:
  S3 upload → ??? → 브로커가 인식 ✗
```

AutoMQ는 S3 버킷을 직접 스캔하지 않는다.
모든 데이터 접근은 **KRaft 메타데이터 레지스트리를 거친다:**

```
Consumer 요청
    │
    ▼
KRaft: "이 topic-partition은 streamId N이다"
    │
    ▼
KRaft: "streamId N의 데이터는 objectId M에 있다"
    │
    ▼
KRaft: "objectId M의 S3 key는 XXXX이다"
    │
    ▼
S3에서 XXXX 다운로드 → RecordBatch → Consumer에 전달
```

S3에 올린 데이터가 KRaft에 등록되지 않으면 AutoMQ 입장에서 그 데이터는 **존재하지 않는다.**

## 등록이 필요한 KRaft 레코드

Kafka log segment를 AutoMQ에 주입하려면 다음 KRaft 레코드를 **정확한 순서로** 생성해야 한다:

### 1단계: 스트림 생성 (이미 존재하는 토픽이면 스킵)

```
TOPIC_RECORD            → topic 등록 (이미 있으면 불필요)
PARTITION_RECORD        → partition 등록
ASSIGNED_STREAM_ID_RECORD → 새 streamId 할당
S3_STREAM_RECORD        → stream 생성 (streamState=0 → 1)
RANGE_RECORD            → stream의 offset 범위 초기화
```

### 2단계: S3 오브젝트 등록

```
ASSIGNED_S3_OBJECT_ID_RECORD → 새 objectId 할당
S3_OBJECT_RECORD (state=1)   → object 생성 (PREPARED)
S3_OBJECT_RECORD (state=2)   → object 커밋 (COMMITTED, size 포함)
```

### 3단계: 오브젝트-스트림 연결

```
S3_STREAM_SET_OBJECT_RECORD  → objectId와 nodeId 연결 (StreamSetObject의 경우)
또는
S3_STREAM_OBJECT_RECORD      → objectId와 streamId/offset 범위 연결 (StreamObject의 경우)
```

### 4단계: 스트림 범위 업데이트

```
RANGE_RECORD                 → stream의 endOffset 업데이트
```

## 구현 방법 분석

### 방법 A: AutoMQ 커스텀 프로토콜 직접 호출

AutoMQ는 Kafka 프로토콜을 확장하여 S3 관련 커스텀 API를 제공한다.
이 API들은 `ElasticControllerApis`에서 처리되며, Kafka의 `NodeToControllerChannelManager`를 통해 호출된다.

**사용 가능한 API:**

| API | 용도 | Request/Response 클래스 |
|-----|------|----------------------|
| `CreateStreams` | 새 stream 생성 | `CreateStreamsRequestData` |
| `OpenStreams` | stream 열기 (state → OPENED) | `OpenStreamsRequestData` |
| `PrepareS3Object` | objectId 미리 할당 | `PrepareS3ObjectRequestData` |
| `CommitStreamSetObject` | StreamSetObject 커밋 | `CommitStreamSetObjectRequestData` |
| `CommitStreamObject` | StreamObject 커밋 | `CommitStreamObjectRequest` |
| `CloseStreams` | stream 닫기 | `CloseStreamsRequestData` |

**호출 순서:**

```
1. PrepareS3Object(preparedCount=1, timeToLiveInMs=3600000)
   → 응답에서 objectId 획득

2. S3에 오브젝트 업로드 (objectId 기반 키로)

3. CommitStreamSetObject(
     nodeId, nodeEpoch, objectId, orderId, objectSize,
     objectStreamRanges: [
       { streamId, epoch, startOffset, endOffset, size }
     ],
     streamObjects: [],
     compactedObjectIds: []
   )
   → KRaft에 레코드 일괄 등록
```

**장점:**
- AutoMQ가 제공하는 공식 경로이므로 가장 안전
- KRaft 레코드 포맷을 직접 다룰 필요 없음

**난점:**
- `ControllerRequestSender`는 `BrokerServer` 인스턴스가 필요 → 외부에서 직접 호출 불가
- Kafka 프로토콜의 커스텀 API key를 알아야 함
- AutoMQ 브로커에 연결하여 Kafka 프로토콜 레벨에서 요청을 보내야 함

**구현 방향:**
AutoMQ의 `kafka-clients` JAR에 커스텀 Request/Response 클래스가 있으므로,
Kafka `AdminClient`를 확장하거나 저수준 `NetworkClient`로 직접 요청을 보낼 수 있다.

```java
// AutoMQ kafka-clients JAR에서 제공하는 클래스들
import org.apache.kafka.common.requests.s3.PrepareS3ObjectRequest;
import org.apache.kafka.common.requests.s3.CommitStreamSetObjectRequest;
import org.apache.kafka.common.message.PrepareS3ObjectRequestData;
import org.apache.kafka.common.message.CommitStreamSetObjectRequestData;
```

### 방법 B: KRaft 레코드 직접 주입

`__cluster_metadata` 토픽에 바이너리 레코드를 직접 쓰는 방법.

**장점:**
- 브로커가 꺼져있어도 가능 (오프라인 변환)

**난점:**
- KRaft 레코드는 Kafka 바이너리 프로토콜로 인코딩됨 (JSON이 아님)
- 레코드 포맷이 AutoMQ 버전마다 달라질 수 있음
- KRaft의 epoch, offset 관리를 직접 해야 함
- **가장 fragile한 방법** — 잘못 주입하면 클러스터가 깨질 수 있음

### 방법 C: AutoMQ의 내부 클래스 직접 활용

`ControllerStreamManager`와 `ControllerObjectManager`를 직접 인스턴스화하여 사용.

**호출 흐름:**

```java
// 1. StreamManager로 stream 생성
StreamManager streamManager = new ControllerStreamManager(...);
long streamId = streamManager.createStream(tags).get();
streamManager.openStream(streamId, epoch, tags).get();

// 2. ObjectManager로 object 등록
ObjectManager objectManager = new ControllerObjectManager(...);
long objectId = objectManager.prepareObject(1, ttl).get();

// 3. S3에 업로드
s3Client.putObject(...);

// 4. commit
CommitStreamSetObjectRequest req = new CommitStreamSetObjectRequest();
req.setObjectId(objectId);
req.setObjectSize(size);
req.addStreamRange(new ObjectStreamRange(streamId, epoch, startOffset, endOffset, size));
objectManager.commitStreamSetObject(req).get();
```

**장점:**
- AutoMQ의 검증된 로직을 그대로 사용
- KRaft 프로토콜을 직접 다룰 필요 없음

**난점:**
- `ControllerStreamManager` 생성에 `ControllerRequestSender`가 필요
- `ControllerRequestSender` 생성에 `BrokerServer`가 필요
- 결국 방법 A와 동일한 문제로 귀결 — AutoMQ 브로커 프로세스 내부에서만 동작

## 실현 가능성 평가

| 방법 | 구현 난이도 | 안정성 | 오프라인 가능 | 권장도 |
|------|------------|--------|-------------|--------|
| **A: 커스텀 프로토콜** | 중 | 높음 | 불가 (브로커 필요) | **권장** |
| B: KRaft 직접 주입 | 상 | 낮음 | 가능 | 비권장 |
| C: 내부 클래스 | 중 | 중간 | 불가 | 차선 |

## 방법 A 구현 상세 설계

### API Key 확인

AutoMQ 커스텀 API는 Kafka의 표준 API key 범위를 넘어선 확장 API를 사용한다.

```java
// AutoMQ kafka-clients JAR에서 확인 필요:
PrepareS3ObjectRequestData data = new PrepareS3ObjectRequestData();
short apiKey = data.apiKey();  // AutoMQ가 할당한 커스텀 API key
```

### 필요한 의존성

```xml
<!-- AutoMQ의 kafka-clients JAR (커스텀 API 포함) -->
<dependency>
    <groupId>com.automq</groupId>
    <artifactId>kafka-clients</artifactId>
    <version>3.9.0-automq1.5.5</version>
</dependency>
```

기존 Maven Central의 `kafka-clients:3.9.0`이 아닌, AutoMQ Docker 이미지에서 추출한 JAR이 필요하다.

### 구현 단계

```
1. AutoMQ kafka-clients JAR 추출 → 로컬 Maven 설치
2. 커스텀 API key 확인 (PrepareS3Object, CommitStreamSetObject 등)
3. Kafka NetworkClient로 AutoMQ 컨트롤러에 직접 요청 전송
4. 전체 흐름:
   a. PrepareS3Object → objectId 획득
   b. IR → S3 오브젝트 빌드 → S3 업로드
   c. CommitStreamSetObject → KRaft에 메타데이터 등록
   d. AutoMQ consumer로 검증
```

### 대안: Kafka MirrorMaker 방식

위 방법이 너무 복잡하면, 우회 방법으로:

```
Kafka consumer → 메시지 읽기 → AutoMQ producer → 메시지 쓰기
```

이 방식은 Kafka의 표준 프로토콜만 사용하므로 확실히 동작하지만,
**log segment 레벨의 zero-copy 변환이 아니라 메시지 레벨의 재전송**이다.
offset이 보존되지 않고, 메타데이터(producer ID, epoch 등)도 손실될 수 있다.

## 결론

역방향 (Kafka → AutoMQ) 변환의 핵심 장벽은 **KRaft 메타데이터 등록**이다.
AutoMQ 커스텀 프로토콜 (방법 A)이 가장 현실적인 경로이며,
이를 위해 AutoMQ의 `kafka-clients` JAR에서 제공하는 커스텀 Request 클래스를 활용해야 한다.

구현 시 가장 큰 리스크는 **AutoMQ 커스텀 API의 안정성과 문서 부재**이다.
API key, 요청 포맷, 에러 처리가 AutoMQ 소스 코드에서만 확인 가능하다.

---

# Kafka → AutoMQ 역방향 변환: 대안 평가

## 배경

AutoMQ → Kafka 방향은 True E2E 검증 완료 (S3 → Kafka log → consumer consume 성공).
역방향은 **S3에 데이터를 올리는 것만으로는 AutoMQ 브로커가 인식하지 못한다**는 문제가 있다.
AutoMQ는 KRaft 메타데이터 레지스트리를 거쳐서만 S3 데이터에 접근하기 때문이다.

이 문서는 역방향 구현을 위한 세 가지 대안을 동일 기준으로 분석하고 평가한다.

---

## 대안 요약

### 대안 1: 커스텀 Importer (Controller commit 경로 활용)

Kafka segment에서 RecordBatch를 읽어 AutoMQ object 형식으로 재포장하고,
AutoMQ Controller API (`PrepareS3Object` → `CommitStreamSetObject`)를 통해
stream/object 관계를 KRaft에 등록하여 AutoMQ가 "자기 데이터"로 인식하게 만든다.

### 대안 2: Producer API 재전송

Kafka segment 파일을 파싱하여 추출한 개별 메시지를 Kafka Producer API로
AutoMQ 브로커에 전송. AutoMQ의 정식 쓰기 경로(Produce → WAL → Compaction → S3)를
전부 거치므로 KRaft 메타데이터 등록은 브로커가 알아서 처리한다.

### 대안 3: S3 + KRaft 직접 주입

RecordBatch를 AutoMQ object 바이너리(DataBlock + IndexBlock + Footer)로 변환하여
S3에 직접 업로드하고, KRaft `__cluster_metadata` 토픽에 바이너리 레코드를 직접 write하여
메타데이터를 수동으로 완성한다.

---

## AutoMQ의 write path에서의 진입 지점

```
Kafka Log Segment
      │
   RecordBatch 추출
      │
      ├─ 대안 2 ──→ Producer API ──→ Broker ──→ WAL ──→ Compaction ──→ S3 + KRaft
      │              (가장 바깥)       표준 경로 전체를 거침
      │
      ├─ 대안 1 ──→ S3 upload + Controller commit API ──→ S3 + KRaft
      │              (중간 진입)       WAL/Compaction 스킵, commit 경로만 사용
      │
      └─ 대안 3 ──→ S3 upload + KRaft 직접 write
                     (가장 안쪽)       모든 것을 수동으로
```

진입 지점이 안쪽일수록 성능은 좋아지지만, 직접 보장해야 할 것이 많아지고 리스크가 올라간다.

---

## 비교 평가

### 데이터 정합성

| 기준 | 대안 1 | 대안 2 | 대안 3 |
|------|--------|--------|--------|
| Offset 보존 | O (RecordBatch 원본 유지) | **X** (0부터 재채번) | O |
| Producer ID/Epoch 보존 | O | X (새 producer) | O |
| 트랜잭션 마커 보존 | O | 부분적 | 가능하나 극난이도 |
| Consumer offset 연속성 | O | X (timestamp 리셋 필요) | O |
| 메시지 압축 보존 | O (RecordBatch 그대로) | X (해제 후 재압축) | O |
| KRaft 메타 정합성 | 높음 (commit API가 보장) | **완벽** (브로커 처리) | 낮음 (직접 보장) |

### 구현 및 운영

| 기준 | 대안 1 | 대안 2 | 대안 3 |
|------|--------|--------|--------|
| 구현 난이도 | 중 | **낮음** | 극고 |
| 구현 소요 (추정) | 1~2주 | 2~3일 | 3~4주 |
| AutoMQ 버전 종속성 | 중 (API 변경 시 수정) | **없음** (표준 프로토콜) | 극고 (내부 포맷 종속) |
| 운영 리스크 | 중 | **낮음** | 극고 (클러스터 오염 가능) |
| 오프라인 변환 | 불가 (브로커 필요) | 불가 (브로커 필요) | 가능 |
| 디버깅 용이성 | 중 | 높음 | 낮음 |

### 성능 (대용량 이관 시)

| 기준 | 대안 1 | 대안 2 | 대안 3 |
|------|--------|--------|--------|
| 네트워크 사용 | 낮음 (S3 직접) | 높음 (Broker 경유) | **최저** (S3 직접) |
| 브로커 부하 | 낮음 (commit만) | 높음 (full write path) | **없음** |
| 대용량(TB) 적합성 | 높음 | 중 (튜닝으로 개선 가능) | 가장 높음 |
| 처리 속도 | 빠름 | 중 | 가장 빠름 |

---

## 대안별 상세 평가

### 대안 1: 커스텀 Importer

**핵심 아이디어:** AutoMQ의 compaction 완료 후 경로와 동일한 과정을 외부에서 재현한다.

**구현 경로:**
```
1. Kafka log → RecordBatch 추출 (기존 BangBang Reader 활용)
2. RecordBatch → StreamSetObject 바이너리 빌드 (기존 WalObjectBuilder 확장)
3. PrepareS3Object API 호출 → objectId 획득
4. objectId 기반 S3 키로 업로드
5. CommitStreamSetObject API 호출 → KRaft에 메타 등록
```

**BangBang 현재 상태와의 거리:**
- 단계 1, 2: **완료** (KafkaLogReader, WalObjectBuilder)
- 단계 3, 4, 5: **미구현** (AutoMQ kafka-clients JAR의 커스텀 API 호출 필요)

**리스크:**
- AutoMQ 커스텀 API의 API key, 에러 코드가 문서화되어 있지 않음
- `NetworkClient` 레벨에서 직접 요청을 구성해야 함
- 다만 commit API는 AutoMQ 내부에서 compaction마다 수천 번 호출되는 경로이므로
  API 자체는 충분히 안정적

**적합한 시나리오:**
- 데이터 복원, 히스토리 아카이브 이관
- offset 보존이 필수인 경우
- BangBang의 "양방향 변환기" 원래 목적

### 대안 2: Producer API 재전송

**핵심 아이디어:** AutoMQ의 write path를 처음부터 끝까지 정상적으로 태운다.

**구현 경로:**
```
1. Kafka log → RecordBatch → 개별 Record 추출 (압축 해제 포함)
2. 각 Record의 key, value, headers, timestamp를 ProducerRecord로 매핑
3. KafkaProducer.send() → AutoMQ 브로커
4. 브로커가 WAL → Compaction → S3 + KRaft 전부 처리
```

**가장 큰 문제: Offset 재채번**

이것은 단순한 "번호가 달라지는" 수준이 아니라 운영 레벨의 파급이 크다:
- Consumer group의 committed offset이 무효화됨
- 트랜잭션 경계가 깨짐 (원본의 txn marker offset과 불일치)
- Compaction된 토픽에서 삭제된 offset gap이 사라지면서 offset 체계 자체가 달라짐
- `__consumer_offsets` 토픽을 이관하더라도 offset 매핑 테이블 없이는 연속성 불가

**간과하기 쉬운 문제: 압축 해제/재압축**

RecordBatch 안의 레코드들은 snappy, lz4, zstd 등으로 압축되어 있을 수 있다.
Producer API로 보내려면 개별 Record로 풀어야 하므로 압축을 해제해야 하고,
AutoMQ 브로커가 다시 압축한다. 결과적으로 byte 레벨에서 원본과 달라진다.

**적합한 시나리오:**
- 서비스 마이그레이션 (라이브 전환)
- 메시지 내용만 옮기면 되고, consumer는 timestamp 리셋 허용
- 빠른 구현이 필요한 경우

### 대안 3: S3 + KRaft 직접 주입

**핵심 아이디어:** AutoMQ를 완전히 우회하여 저장소와 메타데이터를 수동으로 구성한다.

**대안 1과의 결정적 차이:**

```
대안 1: S3 upload → Controller API 호출 → AutoMQ가 KRaft에 등록
대안 3: S3 upload → KRaft __cluster_metadata에 직접 바이너리 write
```

대안 1은 KRaft 기록을 AutoMQ에 위임하지만, 대안 3은 직접 한다.

**왜 위험한가:**

KRaft `__cluster_metadata`는 일반 Kafka 토픽이 아니라 **합의 프로토콜(Raft)의 로그**다.

```
- 레코드가 바이너리 인코딩 (JSON이 아님)
- epoch, offset, leader election 상태가 레코드에 내장
- 잘못된 레코드 하나가 클러스터 전체를 복구 불가능하게 만들 수 있음
- AutoMQ 버전 업그레이드 시 레코드 스키마가 바뀌면 전면 재구현 필요
```

대안 1이 commit API로 동일한 결과를 달성할 수 있는데, 굳이 KRaft를 직접 건드릴 이유가 없다.
대안 3이 유일하게 우위인 것은 **오프라인 변환** (브로커가 꺼져있을 때)인데,
이 시나리오가 실제로 필요한 경우는 극히 드물다.

**적합한 시나리오:**
- 대안 1이 기술적으로 불가능할 때의 fallback
- AutoMQ 클러스터가 완전히 새로 구축되는 경우 (기존 메타데이터 없음)

---

## 판단 매트릭스

5점 만점, 높을수록 좋음.

| 기준 (가중치) | 대안 1 | 대안 2 | 대안 3 |
|--------------|--------|--------|--------|
| 데이터 충실도 (30%) | 5 | 2 | 5 |
| 구현 용이성 (25%) | 3 | 5 | 1 |
| 운영 안전성 (25%) | 4 | 5 | 1 |
| 성능 (10%) | 4 | 3 | 5 |
| 유지보수성 (10%) | 3 | 5 | 1 |
| **가중 합계** | **3.85** | **3.80** | **2.40** |

대안 1과 2가 근소한 차이이며, 선택은 **목적**에 따라 갈린다.

---

## 결론

### 프로젝트 목적별 권장안

```
"양방향 변환기"를 만드는 것이 목적이라면 → 대안 1
  - BangBang의 원래 목표와 일치
  - 기존 코드(Reader, Builder, KRaft parser) 위에 API 호출만 추가
  - offset/producer state/트랜잭션 보존

"서비스를 Kafka에서 AutoMQ로 이관"이 목적이라면 → 대안 2
  - 가장 빠르고 안전하게 구현 가능
  - offset 리셋만 운영 절차로 감수
  - MM2와 본질적으로 같은 접근이지만 segment 파일에서 직접 읽으므로
    원본 Kafka 클러스터가 꺼져있어도 동작

대안 3은 비권장
  - 대안 1 대비 추가 이점 없이 리스크만 극대화
  - 대안 1이 기술적으로 실패할 경우에만 fallback으로 고려
```

### BangBang 다음 단계

대안 1로 진행할 경우 남은 구현:

```
1. AutoMQ kafka-clients JAR을 로컬 Maven에 설치 (install-automq-deps.sh 확장)
2. 커스텀 API key 확인 (PrepareS3ObjectRequestData.apiKey())
3. NetworkClient 기반 API 호출 구현
   - PrepareS3Object → objectId 획득
   - S3 upload (기존 S3StreamWriter 활용)
   - CommitStreamSetObject → KRaft 등록
4. E2E 검증: Kafka publish → 변환 → AutoMQ consume
```

대안 2로 진행할 경우 남은 구현:

```
1. KafkaLogReader로 RecordBatch 추출 (기존 코드)
2. RecordBatch → 개별 Record 순회 (압축 해제)
3. KafkaProducer로 AutoMQ에 전송
4. E2E 검증: Kafka log → Producer → AutoMQ consume
```

# scripts

빌드 및 인프라 관련 유틸리티 스크립트.

## install-automq-deps.sh

AutoMQ Docker 이미지에서 JAR 파일을 추출하여 로컬 Maven 저장소에 설치한다.
Maven Central에 없는 AutoMQ 전용 JAR을 빌드에 사용하기 위해 필요하다.

### 사전 조건

- `bb-automq` 컨테이너가 실행 중이어야 함 (`docker compose up -d`)
- Maven이 설치되어 있어야 함

### 설치되는 JAR

| Artifact | 소스 | 용도 |
|----------|------|------|
| `com.automq:s3stream:3.9.0-automq1.5.5` | `s3stream-3.9.0.jar` | S3Stream object 읽기/쓰기 |
| `com.automq:kafka-core:3.9.0-automq1.5.5` | `kafka_2.13-3.9.0.jar` | ElasticLogMeta 등 |
| `com.automq:kafka-clients:3.9.0-automq1.5.5` | `kafka-clients-3.9.0.jar` | Kafka 표준 API + AutoMQ 커스텀 S3 API |

### 실행

```bash
./scripts/install-automq-deps.sh
```

## run-e2e-tests.sh

Clean state에서 양방향 E2E 테스트를 실행한다.
인프라 초기화 → 의존성 설치 → 빌드 → 단위 테스트 → 정방향 E2E → 역방향 E2E 순서로 진행.

### 실행

```bash
# 전체 (약 3분)
./scripts/run-e2e-tests.sh

# 인프라 초기화 생략 (이미 떠있을 때)
./scripts/run-e2e-tests.sh --skip-infra

# 한 방향만
./scripts/run-e2e-tests.sh --forward-only
./scripts/run-e2e-tests.sh --reverse-only
```

### 수행 단계

1. `docker compose down -v` → `docker compose up -d`
2. `install-automq-deps.sh` → `mvn clean install`
3. `mvn test` (단위 테스트)
4. AutoMQ에 produce → S3에서 변환 → Kafka에서 consume (정방향)
5. Kafka에 produce → log 추출 → Producer로 AutoMQ에 전송 → AutoMQ에서 consume (역방향)

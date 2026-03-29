#!/bin/bash
set -euo pipefail

# ============================================================
# BangBang E2E Test Script
#
# Clean state에서 양방향 E2E 테스트를 실행한다.
#   1. 인프라 초기화 (docker compose down + up)
#   2. AutoMQ 의존성 설치 + clean build
#   3. 정방향: AutoMQ publish → S3 → Kafka consume
#   4. 역방향: Kafka publish → log 추출 → Producer → AutoMQ consume
#
# 사전 조건:
#   - Docker & Docker Compose
#   - Java 17+, Maven 3.9+
#
# 사용법:
#   ./scripts/run-e2e-tests.sh          # 전체 (clean + build + 양방향)
#   ./scripts/run-e2e-tests.sh --skip-infra   # 인프라 초기화 생략
#   ./scripts/run-e2e-tests.sh --forward-only  # 정방향만
#   ./scripts/run-e2e-tests.sh --reverse-only  # 역방향만
# ============================================================

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$PROJECT_DIR"

SKIP_INFRA=false
FORWARD_ONLY=false
REVERSE_ONLY=false

for arg in "$@"; do
  case $arg in
    --skip-infra) SKIP_INFRA=true ;;
    --forward-only) FORWARD_ONLY=true ;;
    --reverse-only) REVERSE_ONLY=true ;;
    *) echo "Unknown option: $arg"; exit 1 ;;
  esac
done

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

pass() { echo -e "${GREEN}[PASS]${NC} $1"; }
fail() { echo -e "${RED}[FAIL]${NC} $1"; exit 1; }
info() { echo -e "${YELLOW}[INFO]${NC} $1"; }

# ============================================================
# Step 0: 인프라 초기화
# ============================================================
if [ "$SKIP_INFRA" = false ]; then
  info "Resetting infrastructure..."
  docker compose down -v > /dev/null 2>&1 || true
  rm -rf /tmp/kafka-test-data /tmp/reverse-test-data /tmp/offset-mapping.tsv
  docker compose up -d 2>&1 | tail -1
  info "Waiting for containers to become healthy..."
  sleep 15

  # healthy 확인
  for svc in bb-automq bb-kafka bb-minio; do
    status=$(docker inspect --format '{{.State.Health.Status}}' "$svc" 2>/dev/null || echo "unknown")
    if [ "$status" != "healthy" ]; then
      # 추가 대기
      sleep 15
      status=$(docker inspect --format '{{.State.Health.Status}}' "$svc" 2>/dev/null || echo "unknown")
    fi
    if [ "$status" = "healthy" ]; then
      pass "$svc is healthy"
    else
      fail "$svc is not healthy (status: $status)"
    fi
  done
fi

# ============================================================
# Step 1: 의존성 설치 + clean build
# ============================================================
info "Installing AutoMQ dependencies..."
./scripts/install-automq-deps.sh > /dev/null 2>&1
pass "AutoMQ dependencies installed"

info "Building project..."
mvn clean install -q -DskipTests 2>&1
pass "Build successful"

# ============================================================
# Step 2: 단위 테스트 (Level 1)
# ============================================================
info "Running unit tests..."

# Kafka 테스트 데이터 준비
docker exec bb-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic test-topic \
  --partitions 1 --replication-factor 1 > /dev/null 2>&1 || true

for i in $(seq 1 10); do echo "msg-$i"; done | \
  docker exec -i bb-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic test-topic > /dev/null 2>&1

mkdir -p /tmp/kafka-test-data
docker cp bb-kafka:/var/lib/kafka/data/test-topic-0/ /tmp/kafka-test-data/test-topic-0/ > /dev/null 2>&1

mvn test -q 2>&1
pass "Unit tests passed"

# ============================================================
# Step 3: 정방향 E2E — AutoMQ publish → S3 → Kafka consume
# ============================================================
if [ "$REVERSE_ONLY" = false ]; then
  info "=== Forward E2E: AutoMQ → S3 → Kafka ==="

  # AutoMQ에 토픽 + 메시지
  docker exec bb-automq /opt/automq/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic e2e-test \
    --partitions 1 --replication-factor 1 > /dev/null 2>&1 || true

  for i in $(seq 1 5); do echo "e2e-from-automq-$i"; done | \
    docker exec -i bb-automq /opt/automq/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic e2e-test > /dev/null 2>&1

  # Kafka에 restore 토픽
  docker exec bb-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic e2e-restored \
    --partitions 1 --replication-factor 1 > /dev/null 2>&1 || true

  sleep 5  # WAL flush 대기

  RUN_E2E_TESTS=true mvn test -pl bangbang-cli -Dtest=TrueE2ETest -q 2>&1
  pass "Forward E2E: AutoMQ publish → S3 → Kafka consume"
fi

# ============================================================
# Step 4: 역방향 E2E — Kafka publish → log → Producer → AutoMQ consume
# ============================================================
if [ "$FORWARD_ONLY" = false ]; then
  info "=== Reverse E2E: Kafka → log → Producer → AutoMQ ==="

  # Kafka에 토픽 + 메시지
  docker exec bb-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic reverse-test \
    --partitions 1 --replication-factor 1 > /dev/null 2>&1 || true

  for i in $(seq 1 5); do echo "reverse-msg-$i"; done | \
    docker exec -i bb-kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic reverse-test > /dev/null 2>&1

  # log 추출
  rm -rf /tmp/reverse-test-data && mkdir -p /tmp/reverse-test-data
  docker cp bb-kafka:/var/lib/kafka/data/reverse-test-0/ /tmp/reverse-test-data/reverse-test-0/ > /dev/null 2>&1

  # AutoMQ에 대상 토픽
  docker exec bb-automq /opt/automq/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic reverse-imported \
    --partitions 1 --replication-factor 1 > /dev/null 2>&1 || true

  RUN_E2E_TESTS=true mvn test -pl bangbang-cli -Dtest=ReverseProducerE2ETest -q 2>&1
  pass "Reverse E2E: Kafka log → Producer → AutoMQ consume"
fi

# ============================================================
# 결과 요약
# ============================================================
echo ""
echo "============================================"
echo -e "${GREEN}All E2E tests passed!${NC}"
echo "============================================"

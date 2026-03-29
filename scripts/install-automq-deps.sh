#!/bin/bash
set -euo pipefail

# AutoMQ Docker 이미지에서 JAR을 추출하여 로컬 Maven 저장소에 설치
CONTAINER=bb-automq
AUTOMQ_VERSION=3.9.0-automq1.5.5
TMP_DIR=$(mktemp -d)

echo "==> Extracting JARs from ${CONTAINER}..."
docker cp "${CONTAINER}:/opt/automq/kafka/libs/s3stream-3.9.0.jar" "${TMP_DIR}/"
docker cp "${CONTAINER}:/opt/automq/kafka/libs/kafka_2.13-3.9.0.jar" "${TMP_DIR}/"
docker cp "${CONTAINER}:/opt/automq/kafka/libs/kafka-clients-3.9.0.jar" "${TMP_DIR}/"

echo "==> Installing s3stream to local Maven repo..."
mvn install:install-file \
    -Dfile="${TMP_DIR}/s3stream-3.9.0.jar" \
    -DgroupId=com.automq \
    -DartifactId=s3stream \
    -Dversion="${AUTOMQ_VERSION}" \
    -Dpackaging=jar \
    -q

echo "==> Installing kafka-core (AutoMQ) to local Maven repo..."
mvn install:install-file \
    -Dfile="${TMP_DIR}/kafka_2.13-3.9.0.jar" \
    -DgroupId=com.automq \
    -DartifactId=kafka-core \
    -Dversion="${AUTOMQ_VERSION}" \
    -Dpackaging=jar \
    -q

echo "==> Installing kafka-clients (AutoMQ) to local Maven repo..."
mvn install:install-file \
    -Dfile="${TMP_DIR}/kafka-clients-3.9.0.jar" \
    -DgroupId=com.automq \
    -DartifactId=kafka-clients \
    -Dversion="${AUTOMQ_VERSION}" \
    -Dpackaging=jar \
    -q

rm -rf "${TMP_DIR}"
echo "==> Done. AutoMQ dependencies installed to ~/.m2/repository/com/automq/"

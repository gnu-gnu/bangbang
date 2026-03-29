package com.gnu.bangbang.cli;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.kafka.KafkaLogWriter;
import com.gnu.bangbang.s3stream.KRaftMetadataParser;
import com.gnu.bangbang.s3stream.S3Config;
import com.gnu.bangbang.s3stream.S3StreamReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * True E2E: AutoMQ에 publish → S3에서 읽기 → Kafka log로 변환 → Kafka에 마운트 → Kafka에서 consume
 *
 * 사전 조건:
 *   - docker-compose 환경 (bb-automq, bb-kafka, bb-minio) 실행 중
 *   - AutoMQ에 e2e-test 토픽이 있고 메시지가 produce되어 있어야 함
 */
class TrueE2ETest {

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_E2E_TESTS", matches = "true")
    void automqPublish_kafkaConsume(@TempDir Path tempDir) throws Exception {
        // ============================================================
        // Step 1: AutoMQ 원본 메시지 확인
        // ============================================================
        List<String> originalMessages = consumeFromBroker("bb-automq",
                "/opt/automq/kafka/bin/kafka-console-consumer.sh",
                "e2e-test", 5);
        System.out.println("=== Original messages from AutoMQ ===");
        originalMessages.forEach(m -> System.out.println("  " + m));
        assertFalse(originalMessages.isEmpty(), "Should have original messages");

        // ============================================================
        // Step 2: KRaft metadata에서 stream → topic 매핑 추출
        // ============================================================
        KRaftMetadataParser kraft = new KRaftMetadataParser();
        kraft.parseFromContainer("bb-automq",
                "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log");
        Map<Long, S3StreamReader.StreamMapping> mapping = kraft.getStreamToTopicMapping();

        // ============================================================
        // Step 3: S3에서 데이터 읽기 → IR → Kafka log 생성
        // ============================================================
        S3Config config = S3Config.localMinIO("minioadmin", "minioadmin");
        try (S3StreamReader reader = new S3StreamReader(config)) {
            List<PartitionData> all = reader.readAll(mapping);

            PartitionData e2ePartition = all.stream()
                    .filter(pd -> "e2e-test".equals(pd.topic()) && pd.partition() == 0)
                    .findFirst()
                    .orElse(null);
            assertNotNull(e2ePartition, "Should find e2e-test partition in S3");

            int batches = e2ePartition.segments().stream().mapToInt(s -> s.records().size()).sum();
            System.out.printf("Found e2e-test-0: %d batches%n", batches);
            assertTrue(batches > 0);

            // Kafka log로 기록
            new KafkaLogWriter().writePartition(e2ePartition, tempDir);
        }

        Path convertedDir = tempDir.resolve("e2e-test-0");
        assertTrue(convertedDir.toFile().exists());

        // ============================================================
        // Step 4: Kafka 컨테이너에 새 토픽 생성 후 로그 교체
        // ============================================================
        String kafkaTopic = "e2e-restored";

        // 토픽 생성 (빈 토픽)
        exec("docker", "exec", "bb-kafka", "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server", "localhost:9092",
                "--create", "--topic", kafkaTopic,
                "--partitions", "1", "--replication-factor", "1");

        // 로컬 파일 퍼미션을 열어둠 (docker cp가 호스트 UID로 복사하므로)
        exec("chmod", "-R", "a+rw", convertedDir.toString());

        // Kafka 중지
        exec("docker", "stop", "bb-kafka");

        // 변환된 로그를 Kafka 데이터 디렉토리에 복사
        exec("docker", "cp",
                convertedDir.toString() + "/.",
                "bb-kafka:/var/lib/kafka/data/" + kafkaTopic + "-0/");

        // Kafka 재시작
        exec("docker", "start", "bb-kafka");

        // healthy 될 때까지 대기
        waitForHealthy("bb-kafka", 60);

        // ============================================================
        // Step 5: Kafka에서 consume하여 원본과 비교
        // ============================================================
        List<String> restoredMessages = consumeFromBroker("bb-kafka",
                "/opt/kafka/bin/kafka-console-consumer.sh",
                kafkaTopic, 5);
        System.out.println("=== Restored messages from Kafka ===");
        restoredMessages.forEach(m -> System.out.println("  " + m));

        // ============================================================
        // Step 6: 메시지 비교
        // ============================================================
        assertEquals(originalMessages.size(), restoredMessages.size(),
                "Message count should match");
        assertEquals(originalMessages, restoredMessages,
                "Messages should be identical");

        System.out.println("\n=== TRUE E2E PASSED: AutoMQ publish → S3 → Kafka consume ===");
    }

    private List<String> consumeFromBroker(String container, String consumerScript,
                                           String topic, int maxMessages) throws Exception {
        ProcessBuilder pb = new ProcessBuilder(
                "docker", "exec", container, consumerScript,
                "--bootstrap-server", "localhost:9092",
                "--topic", topic,
                "--from-beginning",
                "--max-messages", String.valueOf(maxMessages),
                "--timeout-ms", "15000"
        );
        pb.redirectErrorStream(true);
        Process process = pb.start();

        List<String> messages = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream()))) {
            String line;
            while ((line = reader.readLine()) != null) {
                // kafka-console-consumer 출력에서 실제 메시지만 필터
                if (!line.startsWith("[") && !line.contains("ERROR") &&
                        !line.contains("Processed") && !line.isEmpty()) {
                    messages.add(line);
                }
            }
        }
        process.waitFor();
        return messages;
    }

    private void exec(String... cmd) throws Exception {
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
            String output = reader.lines().collect(Collectors.joining("\n"));
            int exit = p.waitFor();
            if (exit != 0 && !output.contains("already exists")) {
                System.err.println("Command failed: " + String.join(" ", cmd));
                System.err.println(output);
            }
        }
    }

    private void waitForHealthy(String container, int timeoutSeconds) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutSeconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
            ProcessBuilder pb = new ProcessBuilder(
                    "docker", "inspect", "--format", "{{.State.Health.Status}}", container);
            Process p = pb.start();
            String status;
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
                status = reader.readLine();
            }
            p.waitFor();
            if ("healthy".equals(status)) return;
            Thread.sleep(2000);
        }
        fail("Container " + container + " did not become healthy within " + timeoutSeconds + "s");
    }
}

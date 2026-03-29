package com.gnu.bangbang.cli;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.kafka.KafkaLogReader;
import com.gnu.bangbang.s3stream.OffsetMappingTable;
import com.gnu.bangbang.s3stream.ProducerBasedImporter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 역방향 E2E (Producer 기반):
 *   Kafka에 publish → log 추출 → KafkaLogReader → ProducerBasedImporter → AutoMQ consume
 *
 * 사전 조건:
 *   - bb-kafka에 reverse-test 토픽이 있고 메시지가 produce됨
 *   - /tmp/reverse-test-data에 Kafka log가 추출됨
 *   - bb-automq가 떠있음
 */
class ReverseProducerE2ETest {

    private static final Path KAFKA_LOG_DIR = Path.of("/tmp/reverse-test-data");

    static boolean dataExists() {
        return Files.exists(KAFKA_LOG_DIR.resolve("reverse-test-0/00000000000000000000.log"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_E2E_TESTS", matches = "true")
    void kafkaLogToAutomqViaProducer() throws Exception {
        assertTrue(dataExists(), "Kafka log data must exist at " + KAFKA_LOG_DIR);

        // Step 1: 원본 Kafka 메시지 확인
        List<String> originalMessages = consumeFromBroker("bb-kafka",
                "/opt/kafka/bin/kafka-console-consumer.sh", "reverse-test", 5);
        System.out.println("=== Original Kafka messages ===");
        originalMessages.forEach(m -> System.out.println("  " + m));
        assertFalse(originalMessages.isEmpty());

        // Step 2: Kafka log → IR
        KafkaLogReader reader = new KafkaLogReader();
        PartitionData partition = reader.readPartition(
                KAFKA_LOG_DIR.resolve("reverse-test-0"), "reverse-test", 0);
        int totalBatches = partition.segments().stream().mapToInt(s -> s.records().size()).sum();
        System.out.printf("Kafka log: %d segments, %d batches%n",
                partition.segments().size(), totalBatches);

        // Step 3: IR → Producer → AutoMQ
        // AutoMQ에 별도 토픽으로 전송 (기존 reverse-test와 충돌 방지)
        String targetTopic = "reverse-imported";

        // 토픽이 없으면 자동 생성되도록 AutoMQ 설정에 의존하거나, 미리 생성
        exec("docker", "exec", "bb-automq", "/opt/automq/kafka/bin/kafka-topics.sh",
                "--bootstrap-server", "localhost:9092",
                "--create", "--topic", targetTopic,
                "--partitions", "1", "--replication-factor", "1");

        OffsetMappingTable mappingTable = new OffsetMappingTable();
        try (ProducerBasedImporter importer = new ProducerBasedImporter("localhost:19092")) {
            long recordCount = importer.importPartition(partition, targetTopic, mappingTable);
            System.out.printf("Imported %d records to AutoMQ topic '%s'%n", recordCount, targetTopic);
            assertTrue(recordCount > 0);
        }

        // Offset 매핑 테이블 출력
        System.out.println("=== Offset Mapping Table ===");
        for (OffsetMappingTable.Entry e : mappingTable.entries()) {
            System.out.printf("  %s-%d: source=%d → target=%d (ts=%d)%n",
                    e.topic(), e.partition(), e.sourceOffset(), e.targetOffset(), e.timestamp());
        }
        assertTrue(mappingTable.size() >= originalMessages.size(),
                "Mapping table should have at least one entry per original record");

        // 매핑 테이블 파일 저장
        Path mappingFile = Path.of("/tmp/offset-mapping.tsv");
        mappingTable.save(mappingFile);
        System.out.println("Saved mapping to: " + mappingFile);

        // Step 4: AutoMQ consumer로 검증
        Thread.sleep(3000); // flush 대기

        List<String> importedMessages = consumeFromBroker("bb-automq",
                "/opt/automq/kafka/bin/kafka-console-consumer.sh", targetTopic,
                mappingTable.size());
        System.out.println("=== Imported messages from AutoMQ ===");
        importedMessages.forEach(m -> System.out.println("  " + m));

        // Step 5: 원본 메시지가 모두 포함되어 있는지 확인
        for (String orig : originalMessages) {
            assertTrue(importedMessages.contains(orig),
                    "AutoMQ should contain original message: " + orig);
        }

        System.out.println("\n=== REVERSE E2E PASSED: Kafka log → Producer → AutoMQ consume ===");
    }

    private List<String> consumeFromBroker(String container, String script,
                                           String topic, int max) throws Exception {
        Process p = new ProcessBuilder("docker", "exec", container, script,
                "--bootstrap-server", "localhost:9092",
                "--topic", topic, "--from-beginning",
                "--max-messages", String.valueOf(max),
                "--timeout-ms", "15000").redirectErrorStream(true).start();
        List<String> msgs = new ArrayList<>();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
            String line;
            while ((line = r.readLine()) != null) {
                if (!line.startsWith("[") && !line.contains("ERROR") &&
                        !line.contains("Processed") && !line.isEmpty()) {
                    msgs.add(line);
                }
            }
        }
        p.waitFor();
        return msgs;
    }

    private void exec(String... cmd) throws Exception {
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
            r.lines().forEach(l -> {});
        }
        p.waitFor();
    }
}

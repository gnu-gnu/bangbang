package com.gnu.bangbang.s3stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * KRaft __cluster_metadata 로그에서 AutoMQ의 stream ↔ topic/partition 매핑과
 * object inventory를 추출한다.
 *
 * kafka-dump-log --cluster-metadata-decoder 의 JSON 출력을 파싱하는 방식.
 * KRaft 레코드는 바이너리 인코딩이라 직접 파싱하려면 Kafka metadata 디코더가 필요한데,
 * 이미 AutoMQ에 내장된 kafka-dump-log를 활용하는 것이 가장 안정적이다.
 */
public class KRaftMetadataParser {

    private static final Logger log = LoggerFactory.getLogger(KRaftMetadataParser.class);

    private static final Pattern TYPE_PATTERN = Pattern.compile("\"type\":\"([^\"]+)\"");
    private static final Pattern TOPIC_NAME_PATTERN = Pattern.compile("\"name\":\"([^\"]+)\"");
    private static final Pattern TOPIC_ID_PATTERN = Pattern.compile("\"topicId\":\"([^\"]+)\"");
    private static final Pattern STREAM_ID_PATTERN = Pattern.compile("\"streamId\":(\\d+)");
    private static final Pattern STREAM_STATE_PATTERN = Pattern.compile("\"streamState\":(\\d+)");
    private static final Pattern OBJECT_ID_PATTERN = Pattern.compile("\"objectId\":(\\d+)");
    private static final Pattern OBJECT_SIZE_PATTERN = Pattern.compile("\"objectSize\":(\\d+)");
    private static final Pattern OBJECT_STATE_PATTERN = Pattern.compile("\"objectState\":(\\d+)");
    private static final Pattern TAG_KEY_0_PATTERN = Pattern.compile(
            "\\{\"key\":\"0\",\"value\":\"([^\"]+)\"\\}");
    private static final Pattern TAG_KEY_1_PATTERN = Pattern.compile(
            "\\{\"key\":\"1\",\"value\":\"([^\"]+)\"\\}");

    private final Map<String, String> topicIdToName = new HashMap<>();
    private final Map<Long, StreamInfo> streams = new HashMap<>();
    private final Map<Long, ObjectInfo> objects = new HashMap<>();

    /**
     * AutoMQ 컨테이너의 kafka-dump-log를 실행하여 KRaft metadata를 파싱한다.
     *
     * @param containerName AutoMQ Docker 컨테이너 이름 (e.g. "bb-automq")
     * @param metadataLogPath 컨테이너 내부의 __cluster_metadata 로그 경로
     */
    public void parseFromContainer(String containerName, String metadataLogPath) throws IOException {
        ProcessBuilder pb = new ProcessBuilder(
                "docker", "exec", containerName,
                "/opt/automq/kafka/bin/kafka-dump-log.sh",
                "--files", metadataLogPath,
                "--cluster-metadata-decoder"
        );
        pb.redirectErrorStream(true);

        Process process = pb.start();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream()))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.contains("payload:")) {
                    String payload = line.substring(line.indexOf("payload:") + 9).trim();
                    processRecord(payload);
                }
            }
        }

        try {
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                throw new IOException("kafka-dump-log failed with exit code " + exitCode);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("kafka-dump-log interrupted", e);
        }

        log.info("Parsed KRaft metadata: {} topics, {} streams, {} objects",
                topicIdToName.size(), streams.size(), objects.size());
    }

    /**
     * 로컬에 추출된 kafka-dump-log 출력 파일을 파싱한다.
     */
    public void parseFromDumpOutput(Path dumpOutputFile) throws IOException {
        try (BufferedReader reader = new java.io.BufferedReader(new java.io.FileReader(dumpOutputFile.toFile()))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.contains("payload:")) {
                    String payload = line.substring(line.indexOf("payload:") + 9).trim();
                    processRecord(payload);
                }
            }
        }

        log.info("Parsed KRaft metadata: {} topics, {} streams, {} objects",
                topicIdToName.size(), streams.size(), objects.size());
    }

    private void processRecord(String json) {
        Matcher typeMatcher = TYPE_PATTERN.matcher(json);
        if (!typeMatcher.find()) return;
        String type = typeMatcher.group(1);

        switch (type) {
            case "TOPIC_RECORD" -> processTopicRecord(json);
            case "S3_STREAM_RECORD" -> processStreamRecord(json);
            case "S3_OBJECT_RECORD" -> processObjectRecord(json);
        }
    }

    private void processTopicRecord(String json) {
        String name = extractString(TOPIC_NAME_PATTERN, json);
        String topicId = extractString(TOPIC_ID_PATTERN, json);
        if (name != null && topicId != null) {
            topicIdToName.put(topicId, name);
        }
    }

    private void processStreamRecord(String json) {
        Long streamId = extractLong(STREAM_ID_PATTERN, json);
        if (streamId == null) return;

        Long state = extractLong(STREAM_STATE_PATTERN, json);
        String topicId = extractString(TAG_KEY_0_PATTERN, json);
        String partitionIdStr = extractString(TAG_KEY_1_PATTERN, json);

        if (topicId != null && partitionIdStr != null) {
            try {
                int partitionId = Integer.parseInt(partitionIdStr);
                streams.put(streamId, new StreamInfo(streamId, topicId, partitionId,
                        state != null ? state.intValue() : 0));
            } catch (NumberFormatException e) {
                log.debug("Skipping stream {} with non-numeric partition tag: {}", streamId, partitionIdStr);
            }
        }
    }

    private void processObjectRecord(String json) {
        Long objectId = extractLong(OBJECT_ID_PATTERN, json);
        Long objectSize = extractLong(OBJECT_SIZE_PATTERN, json);
        Long objectState = extractLong(OBJECT_STATE_PATTERN, json);
        if (objectId != null) {
            objects.put(objectId, new ObjectInfo(objectId,
                    objectSize != null ? objectSize : 0,
                    objectState != null ? objectState.intValue() : 0));
        }
    }

    /**
     * dataStreamId → (topic, partition) 매핑을 반환한다.
     * streamState=1 (OPENED)인 스트림만 포함.
     */
    public Map<Long, S3StreamReader.StreamMapping> getStreamToTopicMapping() {
        Map<Long, S3StreamReader.StreamMapping> result = new HashMap<>();
        for (StreamInfo stream : streams.values()) {
            String topicName = topicIdToName.get(stream.topicId);
            if (topicName != null && stream.state == 1) {
                result.put(stream.streamId, new S3StreamReader.StreamMapping(topicName, stream.partitionId));
            }
        }
        return result;
    }

    /**
     * 커밋된 S3 오브젝트 (state=2) 목록을 반환한다.
     */
    public Map<Long, ObjectInfo> getCommittedObjects() {
        Map<Long, ObjectInfo> result = new HashMap<>();
        for (Map.Entry<Long, ObjectInfo> entry : objects.entrySet()) {
            if (entry.getValue().state == 2) {
                result.put(entry.getKey(), entry.getValue());
            }
        }
        return result;
    }

    public Map<String, String> getTopicIdToName() {
        return Map.copyOf(topicIdToName);
    }

    public Map<Long, StreamInfo> getStreams() {
        return Map.copyOf(streams);
    }

    private static String extractString(Pattern pattern, String json) {
        Matcher m = pattern.matcher(json);
        return m.find() ? m.group(1) : null;
    }

    private static Long extractLong(Pattern pattern, String json) {
        Matcher m = pattern.matcher(json);
        return m.find() ? Long.parseLong(m.group(1)) : null;
    }

    public record StreamInfo(long streamId, String topicId, int partitionId, int state) {
    }

    public record ObjectInfo(long objectId, long objectSize, int state) {
    }
}

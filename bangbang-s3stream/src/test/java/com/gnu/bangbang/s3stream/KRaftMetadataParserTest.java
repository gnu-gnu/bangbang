package com.gnu.bangbang.s3stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class KRaftMetadataParserTest {

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_INTEGRATION_TESTS", matches = "true")
    void shouldParseStreamToTopicMapping() throws Exception {
        KRaftMetadataParser parser = new KRaftMetadataParser();
        parser.parseFromContainer("bb-automq",
                "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log");

        // topic 확인
        Map<String, String> topics = parser.getTopicIdToName();
        System.out.println("Topics: " + topics.values());
        assertTrue(topics.containsValue("test-topic"), "Should find test-topic");
        assertTrue(topics.containsValue("convert-test"), "Should find convert-test");

        // stream → topic 매핑 확인
        Map<Long, S3StreamReader.StreamMapping> mapping = parser.getStreamToTopicMapping();
        System.out.println("Stream mappings (" + mapping.size() + "):");
        mapping.forEach((streamId, m) ->
                System.out.printf("  stream %d → %s-%d%n", streamId, m.topic(), m.partition()));

        assertFalse(mapping.isEmpty(), "Should have stream mappings");

        boolean hasTestTopic = mapping.values().stream()
                .anyMatch(m -> "test-topic".equals(m.topic()));
        assertTrue(hasTestTopic, "Should have mapping for test-topic");

        // committed objects
        Map<Long, KRaftMetadataParser.ObjectInfo> objects = parser.getCommittedObjects();
        System.out.printf("Committed objects: %d%n", objects.size());
        objects.forEach((id, info) ->
                System.out.printf("  object %d: size=%d%n", id, info.objectSize()));
    }
}

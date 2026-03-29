package com.gnu.bangbang.s3stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * 원본 Kafka offset → 대상 AutoMQ offset 매핑 테이블.
 *
 * 마이그레이션 후 consumer group의 committed offset을 변환하거나,
 * 특정 메시지를 추적(tracing)할 때 사용한다.
 *
 * 파일 포맷 (TSV):
 *   topic  partition  sourceOffset  targetOffset  timestamp
 */
public class OffsetMappingTable {

    private static final Logger log = LoggerFactory.getLogger(OffsetMappingTable.class);

    private final List<Entry> entries = new ArrayList<>();

    public void add(String topic, int partition, long sourceOffset, long targetOffset, long timestamp) {
        entries.add(new Entry(topic, partition, sourceOffset, targetOffset, timestamp));
    }

    public int size() {
        return entries.size();
    }

    /**
     * 원본 offset으로 대상 offset을 조회한다.
     *
     * @return 대상 offset, 없으면 -1
     */
    public long lookupTarget(String topic, int partition, long sourceOffset) {
        for (Entry e : entries) {
            if (e.topic.equals(topic) && e.partition == partition && e.sourceOffset == sourceOffset) {
                return e.targetOffset;
            }
        }
        return -1;
    }

    /**
     * 원본 offset 범위에 해당하는 대상 offset 범위를 반환한다.
     * consumer group offset 변환에 사용.
     *
     * @param sourceOffset 원본 committed offset
     * @return 대상에서 동일 위치의 offset (가장 가까운 것), 없으면 -1
     */
    public long lookupTargetClosest(String topic, int partition, long sourceOffset) {
        long closest = -1;
        long minDiff = Long.MAX_VALUE;
        for (Entry e : entries) {
            if (e.topic.equals(topic) && e.partition == partition) {
                long diff = Math.abs(e.sourceOffset - sourceOffset);
                if (diff < minDiff) {
                    minDiff = diff;
                    closest = e.targetOffset;
                }
            }
        }
        return closest;
    }

    /**
     * TSV 파일로 저장한다.
     */
    public void save(Path file) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(file)) {
            writer.write("# topic\tpartition\tsourceOffset\ttargetOffset\ttimestamp");
            writer.newLine();
            for (Entry e : entries) {
                writer.write(String.format("%s\t%d\t%d\t%d\t%d",
                        e.topic, e.partition, e.sourceOffset, e.targetOffset, e.timestamp));
                writer.newLine();
            }
        }
        log.info("Saved offset mapping table: {} entries to {}", entries.size(), file);
    }

    /**
     * TSV 파일에서 로드한다.
     */
    public static OffsetMappingTable load(Path file) throws IOException {
        OffsetMappingTable table = new OffsetMappingTable();
        for (String line : Files.readAllLines(file)) {
            if (line.startsWith("#") || line.isBlank()) continue;
            String[] parts = line.split("\t");
            table.add(parts[0], Integer.parseInt(parts[1]),
                    Long.parseLong(parts[2]), Long.parseLong(parts[3]), Long.parseLong(parts[4]));
        }
        log.info("Loaded offset mapping table: {} entries from {}", table.size(), file);
        return table;
    }

    public List<Entry> entries() {
        return List.copyOf(entries);
    }

    public record Entry(String topic, int partition, long sourceOffset, long targetOffset, long timestamp) {
    }
}

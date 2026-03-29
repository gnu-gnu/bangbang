package com.gnu.bangbang.s3stream;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.ir.SegmentData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;


/**
 * AutoMQ S3 버킷에서 WAL 오브젝트를 읽어 IR(PartitionData)로 변환한다.
 *
 * WAL 메타데이터에서 streamMap을 자동 추출하여 데이터 스트림만 필터링한다.
 * topic/partition 이름은 외부에서 StreamMapping으로 제공하거나,
 * Admin API 결과를 TopicStreamMapper로 조합하여 자동 매핑할 수 있다.
 */
public class S3StreamReader implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(S3StreamReader.class);

    private final S3Config config;
    private final S3ObjectInventory inventory;
    private final WalObjectParser walParser;
    private final CompactedObjectParser compactedParser;

    public S3StreamReader(S3Config config) {
        this.config = config;
        this.inventory = new S3ObjectInventory(config);
        this.walParser = new WalObjectParser();
        this.compactedParser = new CompactedObjectParser();
    }

    /**
     * 모든 WAL 오브젝트를 읽어서 데이터 스트림만 추출하고 PartitionData로 변환한다.
     *
     * @param streamMapping dataStreamId → (topic, partition) 매핑. null이면 자동 명명.
     * @return partition별 데이터 리스트
     */
    public List<PartitionData> readAll(Map<Long, StreamMapping> streamMapping) {
        ParseResult parseResult = downloadAndParse();

        // streamMapping이 제공되면 매핑된 stream만 필터링
        java.util.Set<Long> targetStreams = (streamMapping != null) ? streamMapping.keySet() : null;

        List<PartitionData> results = new ArrayList<>();
        for (Map.Entry<Long, List<RawRecordBatch>> entry : parseResult.batchesByStream.entrySet()) {
            long streamId = entry.getKey();

            if (targetStreams != null && !targetStreams.contains(streamId)) {
                continue;
            }

            List<RawRecordBatch> batches = entry.getValue();
            batches.sort(Comparator.comparingLong(RawRecordBatch::baseOffset));

            String topic;
            int partition;
            if (streamMapping != null && streamMapping.containsKey(streamId)) {
                StreamMapping mapping = streamMapping.get(streamId);
                topic = mapping.topic();
                partition = mapping.partition();
            } else {
                topic = "stream-" + streamId;
                partition = 0;
            }

            SegmentData segment = new SegmentData(
                    batches.isEmpty() ? 0 : batches.get(0).baseOffset(),
                    batches,
                    List.of(), List.of(), List.of(),
                    batches.stream().mapToLong(RawRecordBatch::sizeInBytes).sum()
            );

            PartitionData pd = new PartitionData(topic, partition, List.of(segment),
                    List.of(), Collections.emptyMap());
            results.add(pd);

            log.info("Stream {}: {} batches, topic={}, partition={}",
                    streamId, batches.size(), topic, partition);
        }

        return results;
    }

    /**
     * streamId별 RecordBatch 맵만 반환한다 (매핑 없이 탐색용).
     */
    public Map<Long, List<RawRecordBatch>> readRawByStream() {
        return downloadAndParse().batchesByStream;
    }

    private ParseResult downloadAndParse() {
        Map<Long, List<RawRecordBatch>> batchesByStream = new HashMap<>();

        // 1. Compacted objects 읽기 (영구 데이터)
        List<S3ObjectInventory.CompactedObjectInfo> compactedObjects =
                inventory.listCompactedObjects(config.dataBucket());
        for (S3ObjectInventory.CompactedObjectInfo obj : compactedObjects) {
            log.debug("Parsing compacted object: {} ({} bytes, id={})", obj.key(), obj.size(), obj.objectId());
            byte[] data = inventory.downloadObject(config.dataBucket(), obj.key());
            Map<Long, List<RawRecordBatch>> parsed = compactedParser.parse(data, obj.objectId());
            for (Map.Entry<Long, List<RawRecordBatch>> entry : parsed.entrySet()) {
                batchesByStream.computeIfAbsent(entry.getKey(), k -> new ArrayList<>())
                        .addAll(entry.getValue());
            }
        }

        // 2. WAL objects 읽기 (아직 compaction 안 된 최신 데이터)
        List<S3ObjectInventory.WalObjectInfo> walObjects = inventory.listWalObjects(config.dataBucket());
        for (S3ObjectInventory.WalObjectInfo walObj : walObjects) {
            log.debug("Parsing WAL object: {} ({} bytes)", walObj.key(), walObj.size());
            byte[] data = inventory.downloadObject(config.dataBucket(), walObj.key());
            Map<Long, List<RawRecordBatch>> parsed = walParser.parse(data);
            for (Map.Entry<Long, List<RawRecordBatch>> entry : parsed.entrySet()) {
                batchesByStream.computeIfAbsent(entry.getKey(), k -> new ArrayList<>())
                        .addAll(entry.getValue());
            }
        }

        log.info("Collected batches for {} streams from {} compacted + {} WAL objects",
                batchesByStream.size(), compactedObjects.size(), walObjects.size());
        return new ParseResult(batchesByStream);
    }

    public void close() {
        inventory.close();
    }

    public record StreamMapping(String topic, int partition) {
    }

    private record ParseResult(
            Map<Long, List<RawRecordBatch>> batchesByStream
    ) {
    }
}

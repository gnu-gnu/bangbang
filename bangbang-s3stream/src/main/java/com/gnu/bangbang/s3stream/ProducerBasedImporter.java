package com.gnu.bangbang.s3stream;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.ir.SegmentData;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.record.Record;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.kafka.clients.producer.RecordMetadata;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka log segment 파일에서 RecordBatch를 읽어 개별 Record를 추출하고,
 * KafkaProducer API로 대상 브로커(AutoMQ)에 전송한다.
 *
 * MirrorMaker2와의 차별점:
 *   - 원본 Kafka 클러스터가 꺼져있어도 동작 (파일 기반)
 *   - 원본 클러스터에 부하 0 (consumer 프로토콜 없이 직접 파일 읽기)
 *   - 디스크 순차 읽기 속도로 RecordBatch 추출
 */
public class ProducerBasedImporter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ProducerBasedImporter.class);

    private final KafkaProducer<byte[], byte[]> producer;

    public ProducerBasedImporter(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        // 벌크 적재 최적화
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 1024 * 1024);  // 1MB batch
        props.put(ProducerConfig.LINGER_MS_CONFIG, 100);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 64 * 1024 * 1024L);  // 64MB buffer
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        this.producer = new KafkaProducer<>(props);
    }

    /**
     * PartitionData (IR)의 모든 RecordBatch에서 개별 Record를 추출하여 대상 토픽에 전송한다.
     *
     * @param partition IR 데이터
     * @param targetTopic 대상 토픽 이름 (null이면 원본 토픽 이름 사용)
     * @return 전송된 레코드 수
     */
    public long importPartition(PartitionData partition, String targetTopic) throws IOException {
        return importPartition(partition, targetTopic, null);
    }

    /**
     * PartitionData를 전송하면서 offset 매핑 테이블을 생성한다.
     *
     * @param partition    IR 데이터
     * @param targetTopic  대상 토픽 이름 (null이면 원본 토픽 이름 사용)
     * @param mappingTable offset 매핑을 기록할 테이블 (null이면 매핑 안 함)
     * @return 전송된 레코드 수
     */
    public long importPartition(PartitionData partition, String targetTopic,
                                OffsetMappingTable mappingTable) throws IOException {
        String topic = (targetTopic != null) ? targetTopic : partition.topic();
        AtomicLong count = new AtomicLong(0);

        // (sourceOffset, Future<RecordMetadata>) 쌍을 추적
        List<PendingSend> pendingSends = new ArrayList<>();

        for (SegmentData segment : partition.segments()) {
            for (RawRecordBatch rawBatch : segment.records()) {
                ByteBuffer buf = rawBatch.rawBuffer();
                org.apache.kafka.common.record.MemoryRecords memRecords =
                        org.apache.kafka.common.record.MemoryRecords.readableRecords(buf);

                for (org.apache.kafka.common.record.RecordBatch batch : memRecords.batches()) {
                    for (Record record : batch) {
                        byte[] key = null;
                        if (record.hasKey()) {
                            ByteBuffer keyBuf = record.key();
                            key = new byte[keyBuf.remaining()];
                            keyBuf.get(key);
                        }

                        byte[] value = null;
                        if (record.hasValue()) {
                            ByteBuffer valBuf = record.value();
                            value = new byte[valBuf.remaining()];
                            valBuf.get(value);
                        }

                        List<Header> headers = new ArrayList<>();
                        for (Header h : record.headers()) {
                            headers.add(new RecordHeader(h.key(), h.value()));
                        }

                        ProducerRecord<byte[], byte[]> producerRecord = new ProducerRecord<>(
                                topic, null, record.timestamp(), key, value, headers);

                        Future<RecordMetadata> future = producer.send(producerRecord);
                        pendingSends.add(new PendingSend(
                                record.offset(), record.timestamp(), future));
                        count.incrementAndGet();
                    }
                }
            }
        }

        // 모든 전송 완료 대기 + 매핑 테이블 구축
        producer.flush();
        for (PendingSend ps : pendingSends) {
            try {
                RecordMetadata meta = ps.future.get();
                if (mappingTable != null) {
                    mappingTable.add(topic, partition.partition(),
                            ps.sourceOffset, meta.offset(), ps.timestamp);
                }
            } catch (Exception e) {
                log.error("Failed to send record (sourceOffset={}): {}", ps.sourceOffset, e.getMessage());
                throw new IOException("Producer send failed", e);
            }
        }

        log.info("Imported {}-{}: {} records to topic '{}'",
                partition.topic(), partition.partition(), count.get(), topic);
        return count.get();
    }

    private record PendingSend(long sourceOffset, long timestamp, Future<RecordMetadata> future) {
    }

    @Override
    public void close() {
        producer.close();
    }
}

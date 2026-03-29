package com.gnu.bangbang.s3stream;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.ir.SegmentData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.net.URI;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * IR(PartitionData)을 AutoMQ WAL 오브젝트 포맷으로 변환하여 S3/MinIO에 업로드한다.
 */
public class S3StreamWriter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(S3StreamWriter.class);

    private final S3Config config;
    private final S3Client s3Client;
    private final WalObjectBuilder builder;

    public S3StreamWriter(S3Config config) {
        this.config = config;
        this.s3Client = S3Client.builder()
                .endpointOverride(URI.create(config.endpoint()))
                .region(Region.of(config.region()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(config.accessKey(), config.secretKey())))
                .forcePathStyle(true)
                .build();
        this.builder = new WalObjectBuilder();
    }

    /**
     * PartitionData를 WAL 오브젝트로 변환하여 S3에 업로드한다.
     *
     * @param partition  변환할 partition 데이터
     * @param streamId   AutoMQ stream ID
     * @param epoch      leader epoch
     * @param nodeId     broker node ID
     * @param clusterId  AutoMQ cluster ID
     * @return 업로드된 WAL 오브젝트 키 목록
     */
    public List<String> writePartition(PartitionData partition, long streamId, long epoch,
                                       int nodeId, String clusterId) {
        List<String> uploadedKeys = new ArrayList<>();
        long walOffset = 0;

        for (SegmentData segment : partition.segments()) {
            List<RawRecordBatch> batches = segment.records();
            if (batches.isEmpty()) continue;

            // WAL 오브젝트 빌드
            byte[] walBytes = builder.build(streamId, epoch, batches, nodeId, walOffset);

            // S3 키 생성: {hash}/{cluster}/{nodeId}/{epoch}/wal/{start}-{end}
            String key = generateWalKey(clusterId, nodeId, epoch, walOffset, walOffset + walBytes.length);

            // S3 업로드
            s3Client.putObject(
                    PutObjectRequest.builder()
                            .bucket(config.dataBucket())
                            .key(key)
                            .build(),
                    RequestBody.fromBytes(walBytes)
            );

            uploadedKeys.add(key);
            walOffset += walBytes.length;

            log.info("Uploaded WAL object: {} bytes, {} batches", walBytes.length, batches.size());
            log.debug("WAL object key: {}", key);
        }

        return uploadedKeys;
    }

    /**
     * 여러 partition을 한 번에 쓴다.
     */
    public void writeAll(List<PartitionData> partitions, Map<String, Long> topicStreamMapping,
                         long epoch, int nodeId, String clusterId) {
        for (PartitionData pd : partitions) {
            String partKey = pd.topic() + "-" + pd.partition();
            Long streamId = topicStreamMapping.get(partKey);
            if (streamId == null) {
                log.warn("No stream mapping for {}, skipping", partKey);
                continue;
            }
            writePartition(pd, streamId, epoch, nodeId, clusterId);
        }
    }

    private String generateWalKey(String clusterId, int nodeId, long epoch, long start, long end) {
        String namespace = "_kafka_" + clusterId;
        String prefix = md5Hex(namespace).toUpperCase();
        return String.format("%s/%s/%d/%d/wal/%d-%d",
                prefix, namespace, nodeId, epoch, start, end);
    }

    private static String md5Hex(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] digest = md.digest(input.getBytes());
            StringBuilder sb = new StringBuilder();
            for (byte b : digest) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }

    public void close() {
        s3Client.close();
    }
}

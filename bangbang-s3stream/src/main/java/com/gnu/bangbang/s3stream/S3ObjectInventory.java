package com.gnu.bangbang.s3stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * MinIO/S3 버킷을 순회하여 AutoMQ WAL 오브젝트 목록을 수집한다.
 * WAL 오브젝트 경로 패턴: {hash}/{cluster}/{nodeId}/{epoch}/wal/{start}-{end}
 */
public class S3ObjectInventory implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(S3ObjectInventory.class);

    // WAL 오브젝트 경로 패턴: {hash}/{cluster}/{nodeId}/{epoch}/wal/{start}-{end}
    private static final Pattern WAL_KEY_PATTERN = Pattern.compile(
            "^([0-9A-Fa-f]+)/([^/]+)/(\\d+)/(\\d+)/wal/(\\d+)-(\\d+)$");

    // Compacted 오브젝트 경로 패턴: {objectIdHex}/{cluster}/{objectId}
    private static final Pattern COMPACTED_KEY_PATTERN = Pattern.compile(
            "^([0-9A-Fa-f]+)/([^/]+)/(\\d+)$");

    private final S3Client s3Client;

    public S3ObjectInventory(S3Config config) {
        this.s3Client = S3Client.builder()
                .endpointOverride(URI.create(config.endpoint()))
                .region(Region.of(config.region()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(config.accessKey(), config.secretKey())))
                .forcePathStyle(true)
                .build();
    }

    /**
     * 버킷의 모든 WAL 오브젝트 키를 반환한다.
     */
    public List<WalObjectInfo> listWalObjects(String bucket) {
        List<WalObjectInfo> results = new ArrayList<>();
        String continuationToken = null;

        do {
            ListObjectsV2Request.Builder reqBuilder = ListObjectsV2Request.builder()
                    .bucket(bucket)
                    .maxKeys(1000);
            if (continuationToken != null) {
                reqBuilder.continuationToken(continuationToken);
            }

            ListObjectsV2Response resp = s3Client.listObjectsV2(reqBuilder.build());

            for (S3Object obj : resp.contents()) {
                Matcher m = WAL_KEY_PATTERN.matcher(obj.key());
                if (m.matches()) {
                    results.add(new WalObjectInfo(
                            obj.key(),
                            obj.size(),
                            m.group(2),  // clusterId
                            Integer.parseInt(m.group(3)),  // nodeId
                            Long.parseLong(m.group(4)),    // epoch
                            Long.parseLong(m.group(5)),    // startOffset
                            Long.parseLong(m.group(6))     // endOffset
                    ));
                }
            }

            continuationToken = resp.isTruncated() ? resp.nextContinuationToken() : null;
        } while (continuationToken != null);

        log.info("Found {} WAL objects in bucket {}", results.size(), bucket);
        return results;
    }

    private static final long MAX_OBJECT_SIZE = 512L * 1024 * 1024; // 512MB

    /**
     * S3에서 오브젝트의 raw bytes를 다운로드한다. 다운로드 전 크기를 확인하여 OOM을 방지한다.
     */
    public byte[] downloadObject(String bucket, String key) {
        long contentLength = s3Client.headObject(b -> b.bucket(bucket).key(key)).contentLength();
        if (contentLength > MAX_OBJECT_SIZE) {
            throw new IllegalStateException("S3 object too large: " + key
                    + " (" + contentLength + " bytes, max " + MAX_OBJECT_SIZE + ")");
        }
        return s3Client.getObjectAsBytes(b -> b.bucket(bucket).key(key)).asByteArray();
    }

    /**
     * Compacted 오브젝트 (StreamSetObject, StreamObject) 키를 반환한다.
     * WAL이 아닌 정규 오브젝트만 포함.
     */
    public List<CompactedObjectInfo> listCompactedObjects(String bucket) {
        List<CompactedObjectInfo> results = new ArrayList<>();
        String continuationToken = null;

        do {
            ListObjectsV2Request.Builder reqBuilder = ListObjectsV2Request.builder()
                    .bucket(bucket)
                    .maxKeys(1000);
            if (continuationToken != null) {
                reqBuilder.continuationToken(continuationToken);
            }

            ListObjectsV2Response resp = s3Client.listObjectsV2(reqBuilder.build());

            for (S3Object obj : resp.contents()) {
                String key = obj.key();
                // WAL, reservation 등 제외
                if (key.contains("/wal/") || key.contains("reservation")) continue;

                Matcher m = COMPACTED_KEY_PATTERN.matcher(key);
                if (m.matches()) {
                    results.add(new CompactedObjectInfo(
                            key,
                            obj.size(),
                            Long.parseLong(m.group(3))  // objectId
                    ));
                }
            }

            continuationToken = resp.isTruncated() ? resp.nextContinuationToken() : null;
        } while (continuationToken != null);

        log.info("Found {} compacted objects in bucket {}", results.size(), bucket);
        return results;
    }

    public void close() {
        s3Client.close();
    }

    /**
     * WAL 오브젝트 메타 정보.
     */
    public record WalObjectInfo(
            String key,
            long size,
            String clusterId,
            int nodeId,
            long epoch,
            long startOffset,
            long endOffset
    ) {
    }

    public record CompactedObjectInfo(
            String key,
            long size,
            long objectId
    ) {
    }
}

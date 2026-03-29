package com.gnu.bangbang.s3stream;

/**
 * S3/MinIO 접속 설정.
 */
public record S3Config(
        String endpoint,
        String region,
        String accessKey,
        String secretKey,
        String dataBucket,
        String opsBucket
) {
    public static S3Config localMinIO(String accessKey, String secretKey) {
        return new S3Config(
                "http://localhost:9000",
                "us-east-1",
                accessKey,
                secretKey,
                "automq-data",
                "automq-ops"
        );
    }
}

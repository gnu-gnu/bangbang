package com.gnu.bangbang.cli;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.kafka.KafkaLogWriter;
import com.gnu.bangbang.s3stream.S3Config;
import com.gnu.bangbang.s3stream.S3StreamReader;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.nio.file.Path;
import java.util.List;

@Command(name = "automq2kafka", description = "Convert AutoMQ S3Stream WAL objects to Kafka log directory")
public class Automq2KafkaCommand implements Runnable {

    @Option(names = {"--output-dir"}, required = true, description = "Output Kafka log directory")
    private Path outputDir;

    @Option(names = {"--s3-endpoint"}, defaultValue = "http://localhost:9000", description = "S3/MinIO endpoint")
    private String s3Endpoint;

    @Option(names = {"--s3-region"}, defaultValue = "us-east-1", description = "S3 region")
    private String s3Region;

    @Option(names = {"--s3-access-key"}, description = "S3 access key (default: $S3_ACCESS_KEY env)")
    private String s3AccessKey;

    @Option(names = {"--s3-secret-key"}, description = "S3 secret key (default: $S3_SECRET_KEY env)")
    private String s3SecretKey;

    @Option(names = {"--s3-bucket"}, defaultValue = "automq-data", description = "S3 data bucket")
    private String s3Bucket;

    @Override
    public void run() {
        try {
            String accessKey = CredentialUtil.resolve(s3AccessKey, "S3_ACCESS_KEY");
            String secretKey = CredentialUtil.resolve(s3SecretKey, "S3_SECRET_KEY");

            System.out.println("Reading AutoMQ S3Stream data from: " + s3Endpoint);
            S3Config config = new S3Config(s3Endpoint, s3Region, accessKey, secretKey, s3Bucket, s3Bucket);
            try (S3StreamReader reader = new S3StreamReader(config)) {
                List<PartitionData> partitions = reader.readAll(null);

                KafkaLogWriter writer = new KafkaLogWriter();
                writer.writeAll(partitions, outputDir);

                int totalBatches = partitions.stream()
                        .flatMap(p -> p.segments().stream())
                        .mapToInt(s -> s.records().size())
                        .sum();

                System.out.printf("Done. Converted %d partitions, %d batches total.%n",
                        partitions.size(), totalBatches);
                System.out.println("Output: " + outputDir);
            }
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
            e.printStackTrace();
        }
    }

}

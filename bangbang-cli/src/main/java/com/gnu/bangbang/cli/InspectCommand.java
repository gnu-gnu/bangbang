package com.gnu.bangbang.cli;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.ir.RawRecordBatch;
import com.gnu.bangbang.ir.SegmentData;
import com.gnu.bangbang.kafka.KafkaLogReader;
import com.gnu.bangbang.s3stream.S3Config;
import com.gnu.bangbang.s3stream.S3ObjectInventory;
import com.gnu.bangbang.s3stream.WalObjectParser;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

@Command(name = "inspect", description = "Inspect Kafka log or S3Stream WAL objects")
public class InspectCommand implements Runnable {

    @Option(names = {"--kafka-dir"}, description = "Kafka partition directory to inspect")
    private Path kafkaDir;

    @Option(names = {"--s3-endpoint"}, description = "S3/MinIO endpoint")
    private String s3Endpoint;

    @Option(names = {"--s3-access-key"}, description = "S3 access key")
    private String s3AccessKey;

    @Option(names = {"--s3-secret-key"}, description = "S3 secret key")
    private String s3SecretKey;

    @Option(names = {"--s3-bucket"}, defaultValue = "automq-data", description = "S3 bucket")
    private String s3Bucket;

    @Option(names = {"--limit"}, defaultValue = "10", description = "Max objects to inspect")
    private int limit;

    @Override
    public void run() {
        if (kafkaDir != null) {
            inspectKafka();
        } else if (s3Endpoint != null) {
            inspectS3();
        } else {
            System.err.println("Specify either --kafka-dir or --s3-endpoint");
        }
    }

    private void inspectKafka() {
        try {
            String dirName = kafkaDir.getFileName().toString();
            int lastDash = dirName.lastIndexOf('-');
            if (lastDash <= 0 || lastDash == dirName.length() - 1) {
                System.err.println("Invalid partition directory name: " + dirName
                        + " (expected <topic>-<partition>)");
                return;
            }
            String topic = dirName.substring(0, lastDash);
            int partition = Integer.parseInt(dirName.substring(lastDash + 1));

            KafkaLogReader reader = new KafkaLogReader();
            PartitionData pd = reader.readPartition(kafkaDir, topic, partition);

            System.out.printf("Partition: %s-%d%n", pd.topic(), pd.partition());
            System.out.printf("Segments: %d%n", pd.segments().size());
            System.out.printf("Leader epochs: %d%n", pd.leaderEpochs().size());

            for (SegmentData seg : pd.segments()) {
                System.out.printf("  Segment baseOffset=%d, %d batches, %d bytes%n",
                        seg.baseOffset(), seg.records().size(), seg.byteSize());
                for (RawRecordBatch batch : seg.records()) {
                    System.out.printf("    Batch: offset=%d..%d, size=%d, magic=%d, ts=%d%n",
                            batch.baseOffset(), batch.lastOffset(),
                            batch.sizeInBytes(), batch.magic(), batch.maxTimestamp());
                }
            }
        } catch (Exception e) {
            System.err.println("Error inspecting Kafka dir: " + e.getMessage());
        }
    }

    private void inspectS3() {
        try {
            String accessKey = CredentialUtil.resolve(s3AccessKey, "S3_ACCESS_KEY");
            String secretKey = CredentialUtil.resolve(s3SecretKey, "S3_SECRET_KEY");
            S3Config config = new S3Config(s3Endpoint, "us-east-1",
                    accessKey, secretKey, s3Bucket, s3Bucket);
            try (S3ObjectInventory inventory = new S3ObjectInventory(config)) {
                WalObjectParser parser = new WalObjectParser();

                List<S3ObjectInventory.WalObjectInfo> objects = inventory.listWalObjects(s3Bucket);
                System.out.printf("Found %d WAL objects%n", objects.size());

                int inspected = 0;
                for (S3ObjectInventory.WalObjectInfo obj : objects) {
                    if (inspected >= limit) break;
                    if (obj.size() < 100) continue;

                    byte[] data = inventory.downloadObject(s3Bucket, obj.key());
                    Map<Long, List<RawRecordBatch>> result = parser.parse(data);

                    System.out.printf("  %s (%d bytes)%n", obj.key(), obj.size());
                    for (Map.Entry<Long, List<RawRecordBatch>> entry : result.entrySet()) {
                        for (RawRecordBatch batch : entry.getValue()) {
                            System.out.printf("    Stream %d: offset=%d..%d, size=%d%n",
                                    entry.getKey(), batch.baseOffset(), batch.lastOffset(),
                                    batch.sizeInBytes());
                        }
                    }
                    inspected++;
                }
            }
        } catch (Exception e) {
            System.err.println("Error inspecting S3: " + e.getMessage());
        }
    }
}

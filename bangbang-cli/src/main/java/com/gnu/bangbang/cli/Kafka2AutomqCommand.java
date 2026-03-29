package com.gnu.bangbang.cli;

import com.gnu.bangbang.ir.PartitionData;
import com.gnu.bangbang.kafka.KafkaLogReader;
import com.gnu.bangbang.s3stream.OffsetMappingTable;
import com.gnu.bangbang.s3stream.ProducerBasedImporter;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.nio.file.Path;
import java.util.List;

@Command(name = "kafka2automq", description = "Import Kafka log segments into AutoMQ via Producer API")
public class Kafka2AutomqCommand implements Runnable {

    @Option(names = {"--kafka-data-dir"}, required = true, description = "Kafka log data directory")
    private Path kafkaDataDir;

    @Option(names = {"--bootstrap-servers"}, required = true, description = "AutoMQ bootstrap servers")
    private String bootstrapServers;

    @Option(names = {"--target-topic"}, description = "Target topic name (default: use original topic name)")
    private String targetTopic;

    @Option(names = {"--offset-mapping"}, description = "Path to save offset mapping TSV file")
    private Path offsetMappingFile;

    @Override
    public void run() {
        try {
            System.out.println("Reading Kafka log directory: " + kafkaDataDir);
            KafkaLogReader reader = new KafkaLogReader();
            List<PartitionData> partitions = reader.readAll(kafkaDataDir);

            OffsetMappingTable mappingTable = (offsetMappingFile != null) ? new OffsetMappingTable() : null;

            long totalRecords = 0;
            try (ProducerBasedImporter importer = new ProducerBasedImporter(bootstrapServers)) {
                for (PartitionData pd : partitions) {
                    long count = importer.importPartition(pd, targetTopic, mappingTable);
                    totalRecords += count;
                    System.out.printf("  %s-%d: %d records imported%n",
                            pd.topic(), pd.partition(), count);
                }
            }

            if (mappingTable != null && offsetMappingFile != null) {
                mappingTable.save(offsetMappingFile);
                System.out.println("Offset mapping saved to: " + offsetMappingFile);
            }

            System.out.printf("Done. Imported %d partitions, %d records total.%n",
                    partitions.size(), totalRecords);
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
            e.printStackTrace();
        }
    }
}

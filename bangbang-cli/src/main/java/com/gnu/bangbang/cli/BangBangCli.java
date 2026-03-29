package com.gnu.bangbang.cli;

import picocli.CommandLine;
import picocli.CommandLine.Command;

@Command(
        name = "bangbang",
        description = "Kafka ↔ AutoMQ S3Stream Converter",
        mixinStandardHelpOptions = true,
        version = "0.1.0",
        subcommands = {
                Kafka2AutomqCommand.class,
                Automq2KafkaCommand.class,
                InspectCommand.class
        }
)
public class BangBangCli implements Runnable {

    @Override
    public void run() {
        CommandLine.usage(this, System.out);
    }

    public static void main(String[] args) {
        int exitCode = new CommandLine(new BangBangCli()).execute(args);
        System.exit(exitCode);
    }
}

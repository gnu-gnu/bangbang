package com.gnu.bangbang.kafka;

import com.gnu.bangbang.ir.LeaderEpochEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * leader-epoch-checkpoint 등 텍스트 기반 체크포인트 파일을 생성한다.
 */
public class CheckpointWriter {

    private static final Logger log = LoggerFactory.getLogger(CheckpointWriter.class);

    /**
     * leader-epoch-checkpoint 파일 생성.
     */
    public void writeLeaderEpochCheckpoint(List<LeaderEpochEntry> entries, Path file) throws IOException {
        List<String> lines = new ArrayList<>();
        lines.add("0"); // version
        lines.add(String.valueOf(entries.size()));
        for (LeaderEpochEntry entry : entries) {
            lines.add(entry.epoch() + " " + entry.startOffset());
        }
        Files.write(file, lines);
        log.debug("Wrote {} leader epoch entries to {}", entries.size(), file);
    }
}

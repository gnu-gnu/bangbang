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
 * leader-epoch-checkpoint, partition.metadata 등 텍스트 기반 체크포인트 파일 파서.
 */
public class CheckpointReader {

    private static final Logger log = LoggerFactory.getLogger(CheckpointReader.class);

    /**
     * leader-epoch-checkpoint 파일 파싱.
     * 포맷:
     *   0           (version)
     *   N           (entry count)
     *   epoch offset
     *   epoch offset
     *   ...
     */
    public List<LeaderEpochEntry> readLeaderEpochCheckpoint(Path file) throws IOException {
        List<LeaderEpochEntry> entries = new ArrayList<>();

        if (!file.toFile().exists()) {
            return entries;
        }

        List<String> lines = Files.readAllLines(file);
        if (lines.size() < 2) {
            return entries;
        }

        // line 0: version (0 or 1)
        // line 1: entry count
        int entryCount = Integer.parseInt(lines.get(1).trim());

        for (int i = 2; i < 2 + entryCount && i < lines.size(); i++) {
            String line = lines.get(i).trim();
            if (line.isEmpty()) continue;
            String[] parts = line.split("\\s+");
            int epoch = Integer.parseInt(parts[0]);
            long startOffset = Long.parseLong(parts[1]);
            entries.add(new LeaderEpochEntry(epoch, startOffset));
        }

        log.debug("Read {} leader epoch entries from {}", entries.size(), file);
        return entries;
    }

}

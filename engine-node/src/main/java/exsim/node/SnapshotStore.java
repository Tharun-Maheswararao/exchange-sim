package exsim.node;

import exsim.core.MatchingEngine;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Snapshot files for one shard in a directory shared by the shard's nodes. The directory
 * is scoped by the {@code orders} topic id, so a snapshot can never be applied to a
 * different (recreated) log. Files are
 * written to a temporary name and renamed, so readers never see a partial file. Snapshots
 * are canonical, so two nodes writing the same offset produce the same bytes.
 */
final class SnapshotStore {
    private static final Logger log = LoggerFactory.getLogger(SnapshotStore.class);
    private static final int KEEP = 3;

    private final Path dir;
    private final int shard;

    SnapshotStore(Path root, String logId, int shard) throws IOException {
        this.dir = Files.createDirectories(root.resolve(logId).resolve("shard-" + shard));
        this.shard = shard;
    }

    private static String name(long offset) {
        return String.format("snap-%020d.bin", offset);
    }

    void write(MatchingEngine engine) throws IOException {
        long offset = engine.lastOffset();
        byte[] bytes = engine.snapshot();
        Path tmp = dir.resolve(name(offset) + ".tmp-" + ProcessHandle.current().pid());
        Files.write(tmp, bytes);
        Files.move(tmp, dir.resolve(name(offset)), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        prune();
    }

    private List<Path> newestFirst() throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            List<Path> list = new ArrayList<>(files
                    .filter(p -> p.getFileName().toString().matches("snap-\\d{20}\\.bin"))
                    .sorted()
                    .toList());
            java.util.Collections.reverse(list);
            return list;
        }
    }

    private void prune() throws IOException {
        List<Path> files = newestFirst();
        for (int i = KEEP; i < files.size(); i++) {
            Files.deleteIfExists(files.get(i));
        }
    }

    /** Milliseconds since the newest snapshot was written, or Long.MAX_VALUE if none. */
    long newestAgeMillis() {
        try {
            List<Path> files = newestFirst();
            if (files.isEmpty()) {
                return Long.MAX_VALUE;
            }
            FileTime t = Files.getLastModifiedTime(files.get(0));
            return System.currentTimeMillis() - t.toMillis();
        } catch (IOException e) {
            return Long.MAX_VALUE;
        }
    }

    /** Newest snapshot whose digest verifies; falls back to older ones. */
    Optional<MatchingEngine> loadLatest() {
        List<Path> files;
        try {
            files = newestFirst();
        } catch (IOException e) {
            log.warn("cannot list snapshots: {}", e.toString());
            return Optional.empty();
        }
        for (Path f : files) {
            try {
                MatchingEngine e = MatchingEngine.restore(Files.readAllBytes(f));
                if (e.shard() != shard) {
                    log.warn("snapshot {} is for shard {}, skipping", f.getFileName(), e.shard());
                    continue;
                }
                return Optional.of(e);
            } catch (IOException | RuntimeException e) {
                log.warn("snapshot {} unusable ({}), trying an older one", f.getFileName(), e.toString());
            }
        }
        return Optional.empty();
    }
}

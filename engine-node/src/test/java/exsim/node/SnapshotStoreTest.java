package exsim.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import exsim.core.MatchingEngine;
import exsim.core.model.InputEvent.NewOrder;
import exsim.core.model.OrdType;
import exsim.core.model.Side;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SnapshotStoreTest {

    private static MatchingEngine engineAt(int shard, int orders) {
        MatchingEngine e = new MatchingEngine(shard);
        for (int i = 0; i < orders; i++) {
            e.apply(i, new NewOrder(1, i + 1, 1, "AAA", Side.BUY, OrdType.LIMIT, 10, 1_000_000 - i * 100L));
        }
        return e;
    }

    private static List<Path> files(Path dir) throws Exception {
        try (Stream<Path> s = Files.list(dir)) {
            return s.sorted().toList();
        }
    }

    @Test
    void writesAtomicallyKeepsThreeAndRestoresNewest(@TempDir Path root) throws Exception {
        SnapshotStore store = new SnapshotStore(root, "log", 1);
        for (int n = 1; n <= 5; n++) {
            store.write(engineAt(1, n * 10));
        }
        List<Path> files = files(root.resolve("log").resolve("shard-1"));
        assertEquals(3, files.size(), "keeps the newest three: " + files);
        assertTrue(files.stream().noneMatch(p -> p.toString().contains(".tmp")));
        MatchingEngine restored = store.loadLatest().orElseThrow();
        assertEquals(49, restored.lastOffset());
        assertEquals(engineAt(1, 50).stateDigest(), restored.stateDigest());
        assertTrue(store.newestAgeMillis() < 60_000);
    }

    @Test
    void fallsBackPastACorruptSnapshot(@TempDir Path root) throws Exception {
        SnapshotStore store = new SnapshotStore(root, "log", 0);
        store.write(engineAt(0, 20));
        store.write(engineAt(0, 30));
        Path newest = files(root.resolve("log").resolve("shard-0")).get(1);
        byte[] bytes = Files.readAllBytes(newest);
        bytes[bytes.length / 2] ^= 1;
        Files.write(newest, bytes);
        assertEquals(19, store.loadLatest().orElseThrow().lastOffset());
    }

    @Test
    void emptyStoreRestoresNothing(@TempDir Path root) throws Exception {
        assertTrue(new SnapshotStore(root, "log", 0).loadLatest().isEmpty());
        assertEquals(Long.MAX_VALUE, new SnapshotStore(root, "log", 0).newestAgeMillis());
    }
}

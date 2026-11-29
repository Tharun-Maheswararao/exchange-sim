package exsim.protocol;

import exsim.core.codec.Canonical;
import exsim.core.hash.XxHash64;
import java.nio.charset.StandardCharsets;

/**
 * Static symbol-to-shard mapping: XXH64 of the symbol's ASCII bytes modulo the shard
 * count. Fixed for a run; every gateway and the replayer compute the same answer.
 */
public final class ShardMap {
    private final int shards;

    public ShardMap(int shards) {
        if (shards < 1 || shards > 256) {
            throw new IllegalArgumentException("shards must be 1-256: " + shards);
        }
        this.shards = shards;
    }

    public int shards() {
        return shards;
    }

    public int shardOf(String symbol) {
        byte[] b = Canonical.checkSymbol(symbol).getBytes(StandardCharsets.US_ASCII);
        return (int) Long.remainderUnsigned(XxHash64.hash(b), shards);
    }
}

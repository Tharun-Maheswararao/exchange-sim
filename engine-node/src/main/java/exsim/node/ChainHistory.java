package exsim.node;

/**
 * Chain value after each recently applied offset, in a fixed-size ring of primitive
 * arrays. Offsets are added in increasing order, so lookup is a binary search.
 */
public final class ChainHistory {
    private final long[] offsets;
    private final long[] chains;
    private int head; // index of the oldest entry
    private int size;

    public ChainHistory(int capacity) {
        offsets = new long[capacity];
        chains = new long[capacity];
    }

    public void put(long offset, long chain) {
        if (size > 0 && offset <= offsets[index(size - 1)]) {
            throw new IllegalArgumentException("offsets must increase: " + offset);
        }
        if (size == offsets.length) {
            head = (head + 1) % offsets.length;
            size--;
        }
        int i = index(size);
        offsets[i] = offset;
        chains[i] = chain;
        size++;
    }

    /** Chain value after {@code offset}, or null if it is not (or no longer) in the ring. */
    public Long get(long offset) {
        int lo = 0;
        int hi = size - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            long v = offsets[index(mid)];
            if (v < offset) {
                lo = mid + 1;
            } else if (v > offset) {
                hi = mid - 1;
            } else {
                return chains[index(mid)];
            }
        }
        return null;
    }

    public int size() {
        return size;
    }

    private int index(int logical) {
        return (head + logical) % offsets.length;
    }
}

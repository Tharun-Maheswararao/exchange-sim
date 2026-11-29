package exsim.node;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/**
 * Outputs a standby computed but has not yet seen published. Entries are kept in offset
 * order and trimmed once the primary's committed outputs reach them. Never dropped: when
 * full, the node stops consuming {@code orders} instead (falling behind is safe).
 */
public final class StandbyBuffer {
    private final ArrayDeque<ShardProcessor.Entry> entries = new ArrayDeque<>();
    private final int capacity;

    public StandbyBuffer(int capacity) {
        this.capacity = capacity;
    }

    public void add(ShardProcessor.Entry e) {
        ShardProcessor.Entry last = entries.peekLast();
        if (last != null && e.srcOffset() <= last.srcOffset()) {
            throw new IllegalArgumentException("buffer offsets must increase: " + e.srcOffset());
        }
        entries.addLast(e);
    }

    /** Drops every entry at or below {@code publishedUpTo}. */
    public void trimTo(long publishedUpTo) {
        while (!entries.isEmpty() && entries.peekFirst().srcOffset() <= publishedUpTo) {
            entries.pollFirst();
        }
    }

    public List<ShardProcessor.Entry> snapshot() {
        return new ArrayList<>(entries);
    }

    /** Highest buffered offset, or -1 if empty. */
    public long lastOffset() {
        ShardProcessor.Entry last = entries.peekLast();
        return last == null ? -1 : last.srcOffset();
    }

    public void clear() {
        entries.clear();
    }

    public int size() {
        return entries.size();
    }

    public boolean full() {
        return entries.size() >= capacity;
    }

    public boolean belowHalf() {
        return entries.size() < capacity / 2;
    }
}

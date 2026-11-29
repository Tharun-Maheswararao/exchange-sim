package exsim.node;

import java.util.ArrayList;
import java.util.List;

/**
 * Step 4 of the promotion protocol (plan section 5.3). {@code C} is the committed offset,
 * i.e. the next offset to process; {@code X} is the last offset this node has applied.
 *
 * <ul>
 *   <li>X ≥ C: outputs for offsets C..X were computed but never published. Publish them
 *       from the buffer in the first transaction and continue from X + 1.</li>
 *   <li>X &lt; C: the old primary already published up to C − 1. Apply X + 1 .. C − 1 while
 *       discarding outputs, and continue publishing from C.</li>
 * </ul>
 */
public final class Promotion {

    /** {@code resumeAt}: first offset whose outputs this node must publish. */
    public record Plan(List<ShardProcessor.Entry> toPublish, long resumeAt) {
    }

    private Promotion() {
    }

    public static Plan plan(long committed, long lastApplied, List<ShardProcessor.Entry> buffered) {
        if (lastApplied < committed) {
            return new Plan(List.of(), committed);
        }
        List<ShardProcessor.Entry> publish = new ArrayList<>();
        for (ShardProcessor.Entry e : buffered) {
            if (e.srcOffset() >= committed && e.srcOffset() <= lastApplied) {
                publish.add(e);
            }
        }
        return new Plan(publish, lastApplied + 1);
    }
}

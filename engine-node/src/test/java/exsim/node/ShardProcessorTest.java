package exsim.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import exsim.core.model.InputEvent;
import exsim.core.model.InputEvent.NewOrder;
import exsim.core.model.OrdType;
import exsim.core.model.Output;
import exsim.core.model.Side;
import exsim.core.state.BookDigests;
import exsim.protocol.EventCodec;
import exsim.protocol.ExecRecord;
import exsim.protocol.Topics;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

class ShardProcessorTest {

    private static ConsumerRecord<byte[], byte[]> rec(long offset, InputEvent e) {
        ConsumerRecord<byte[], byte[]> r = new ConsumerRecord<>(Topics.ORDERS, 1, offset, null, EventCodec.encode(e));
        r.headers().add(Topics.HDR_GATEWAY_NS, ByteBuffer.allocate(8).putLong(123L).array());
        return r;
    }

    private static final List<InputEvent> FLOW = List.of(
            new NewOrder(1, 1, 1, "AAA", Side.BUY, OrdType.LIMIT, 100, 1_000_000),
            new NewOrder(2, 1, 2, "AAA", Side.SELL, OrdType.LIMIT, 40, 1_000_000),
            new NewOrder(2, 2, 2, "AAA", Side.SELL, OrdType.IOC, 100, 1_000_000),
            new NewOrder(3, 1, 3, "BBB", Side.SELL, OrdType.LIMIT, 10, 250_000));

    @Test
    void remembersItsOwnEndOfDayDigests() {
        // Applied as primary on one node, replayed as standby on another: both keep the
        // digests they computed themselves (verifier check 7 reads them on /digests).
        ShardProcessor primary = new ShardProcessor(1);
        ShardProcessor standby = new ShardProcessor(1);
        for (int i = 0; i < FLOW.size(); i++) {
            primary.apply(rec(10 + i, FLOW.get(i)));
            standby.replay(rec(10 + i, FLOW.get(i)));
        }
        assertNull(primary.endOfDayDigest(), "no digests before EndOfDay");
        var expected = BookDigests.perSymbol(primary.engine().stateView().orders());
        primary.apply(rec(14, new InputEvent.EndOfDay()));
        standby.replay(rec(14, new InputEvent.EndOfDay()));
        assertEquals(expected, primary.endOfDayDigest().symbols());
        assertEquals(primary.endOfDayDigest(), standby.endOfDayDigest());
        assertEquals(1, expected.size(), "only BBB rests: the IOC emptied AAA, and empty symbols are omitted");
        assertEquals("BBB", expected.get(0).symbol());
    }

    @Test
    void routesOutputsAndEndsWithCheckpoint() {
        ShardProcessor p = new ShardProcessor(1);
        List<ConsumerRecord<byte[], byte[]>> batch = new ArrayList<>();
        for (int i = 0; i < FLOW.size(); i++) {
            batch.add(rec(10 + i, FLOW.get(i)));
        }
        List<ProducerRecord<byte[], byte[]>> out = p.process(batch);

        ProducerRecord<byte[], byte[]> lastRec = out.get(out.size() - 1);
        assertEquals(Topics.EXEC_REPORTS, lastRec.topic());
        ExecRecord.Checkpoint cp = assertInstanceOf(ExecRecord.Checkpoint.class, ExecRecord.decode(lastRec.value()));
        assertEquals(13, cp.srcOffset());
        assertEquals(p.engine().chainValue(), cp.chain());

        for (ProducerRecord<byte[], byte[]> r : out) {
            assertEquals(1, r.partition(), "explicit partition = shard");
            assertNotNull(r.headers().lastHeader(Topics.HDR_ENGINE_NS));
            ExecRecord er = ExecRecord.decode(r.value());
            assertTrue(er.srcOffset() >= 10 && er.srcOffset() <= 13);
            if (er instanceof ExecRecord.Report rep) {
                assertNotNull(r.headers().lastHeader(Topics.HDR_GATEWAY_NS), "gateway time is carried through");
                Output o = rep.output();
                if (r.topic().equals(Topics.EXEC_REPORTS)) {
                    assertNotNull(r.key(), "exec reports are keyed by session: " + o);
                } else {
                    assertEquals(Topics.MD_UPDATES, r.topic());
                    assertNull(r.key());
                }
            }
        }
    }

    @Test
    void replayThenProcessMatchesUninterrupted() {
        ShardProcessor whole = new ShardProcessor(0);
        List<ConsumerRecord<byte[], byte[]>> all = new ArrayList<>();
        for (int i = 0; i < FLOW.size(); i++) {
            all.add(rec(i, FLOW.get(i)));
        }
        List<ProducerRecord<byte[], byte[]>> expected = whole.process(all);

        ShardProcessor restarted = new ShardProcessor(0);
        restarted.replay(all.get(0));
        restarted.replay(all.get(1));
        List<ProducerRecord<byte[], byte[]>> tail = restarted.process(all.subList(2, all.size()));

        assertEquals(whole.engine().chainValue(), restarted.engine().chainValue());
        List<ExecRecord> expectedTail = new ArrayList<>();
        for (ProducerRecord<byte[], byte[]> r : expected) {
            ExecRecord er = ExecRecord.decode(r.value());
            if (er.srcOffset() >= 2) {
                expectedTail.add(er);
            }
        }
        List<ExecRecord> actualTail = tail.stream().map(r -> ExecRecord.decode(r.value())).toList();
        assertEquals(expectedTail, actualTail);
    }
}

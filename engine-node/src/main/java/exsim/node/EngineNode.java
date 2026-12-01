package exsim.node;

import exsim.protocol.ExecRecord;
import exsim.protocol.Topics;
import java.net.InetAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Engine process for one shard. Every node boots as STANDBY and runs one single-threaded
 * loop (plan section 5):
 *
 * <ul>
 *   <li><b>Standby:</b> applies every {@code orders} record, buffers outputs above what the
 *       primary has published, trims the buffer from committed {@code exec-reports}, compares
 *       every chain checkpoint with its own chain, and stands for election when caught up.</li>
 *   <li><b>Primary:</b> publishes each batch's outputs, a checkpoint and the consumed offset in
 *       one transaction, renewing its lease as it goes.</li>
 * </ul>
 *
 * <p>Producer rules: only the lease holder creates the transactional producer; every
 * acquisition runs the full promotion protocol; a fenced or failed publish closes the
 * producer and drops to STANDBY with the unpublished outputs moved to the buffer. The
 * engine's state stays valid throughout (it is deterministic), so no reload is needed.
 *
 * <p><b>Pipelined commits</b> ({@code PIPELINE_COMMITS=true}, off by default): the primary
 * hands each batch's transaction to a commit thread and goes on polling and matching the
 * next batch while it commits. There is still one producer and at most one transaction in
 * flight, so the log order and the fencing argument are unchanged; what overlaps is matching
 * batch N+1 with committing batch N. The lease is renewed only when no commit is in flight
 * (as in the serial loop, where the thread is blocked in the commit), so a stuck commit still
 * lets the lease lapse and a standby take over. While a transaction is in flight only the
 * commit thread touches the elector (for large transactions); the main thread waits for the
 * commit to finish before it does.
 */
public final class EngineNode {
    private static final Logger log = LoggerFactory.getLogger(EngineNode.class);

    enum Role { STANDBY, PRIMARY }

    // Configuration
    private final int shard;
    private final String nodeId;
    private final String bootstrap;
    private final int batchMaxRecords;
    private final Duration pollTimeout;
    private final long leaseTtlMillis;
    private final long maxLagToElect;
    private final int retryBackoffMs;
    private final Path chaosDir;
    private final LeaderElector elector;
    private final boolean pipelineCommits;

    // Kafka
    private final TopicPartition ordersTp;
    private final TopicPartition execTp;
    private KafkaConsumer<byte[], byte[]> orders;
    private KafkaConsumer<byte[], byte[]> watcher;
    private Publisher publisher;
    private final ConsumerGroupMetadata group;

    // State (main thread only)
    private ShardProcessor processor;
    private final StandbyBuffer buffer;
    private final ArrayDeque<ExecRecord.Checkpoint> pendingCheckpoints = new ArrayDeque<>();
    private Role role = Role.STANDBY;
    private long publishedUpTo = -1;
    private long resumeAt;
    private boolean ordersPaused;
    private long nextLeaseAttempt;
    private long divergence;
    private long verified;
    private long unverifiable;
    private long promotions;
    private long stepDowns;
    private long fenced;
    private long lastPromotionEpochMs;
    private long txnCount;
    private long txnNanos;

    // Pipelined commits: the transaction in flight on the commit thread, if any
    private record InFlight(List<ShardProcessor.Entry> entries, java.util.concurrent.Future<?> done, long startNanos) {
    }

    private final java.util.concurrent.ExecutorService committer;
    private InFlight inFlight;

    // Snapshots and recovery
    private SnapshotStore snapshots;
    private long snapshotEveryEvents = 50_000;
    private long snapshotIntervalNanos = 30_000_000_000L;
    private long lastSnapshotOffset = -1;
    private long lastSnapshotNanos;
    private long snapshotsWritten;
    private long restoredFrom = -1;
    private long recoveryMs = -1;
    private long startNanos;

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicReference<Status> status = new AtomicReference<>();

    EngineNode(int shard, String nodeId, String bootstrap, int batchMaxRecords, int pollMillis, long leaseTtlMillis,
               long maxLagToElect, int bufferCapacity, int retryBackoffMs, Path chaosDir, LeaderElector elector,
               boolean pipelineCommits) {
        this.shard = shard;
        this.nodeId = nodeId;
        this.bootstrap = bootstrap;
        this.batchMaxRecords = batchMaxRecords;
        this.pollTimeout = Duration.ofMillis(pollMillis);
        this.leaseTtlMillis = leaseTtlMillis;
        this.maxLagToElect = maxLagToElect;
        this.retryBackoffMs = retryBackoffMs;
        this.chaosDir = chaosDir;
        this.elector = elector;
        this.pipelineCommits = pipelineCommits;
        this.committer = pipelineCommits ? java.util.concurrent.Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "commit-shard-" + shard);
            t.setDaemon(true);
            return t;
        }) : null;
        this.ordersTp = new TopicPartition(Topics.ORDERS, shard);
        this.execTp = new TopicPartition(Topics.EXEC_REPORTS, shard);
        this.group = groupMetadata(groupId());
        this.processor = new ShardProcessor(shard);
        this.buffer = new StandbyBuffer(bufferCapacity);
    }

    public static void main(String[] args) throws Exception {
        int shard = Integer.parseInt(env("SHARD", "0"));
        String host = env("NODE_NAME", InetAddress.getLocalHost().getHostName());
        String nodeId = host + "-" + UUID.randomUUID().toString().substring(0, 8);
        long ttl = Long.parseLong(env("LEASE_TTL_MS", "3000"));
        LeaderElector elector = new PostgresLeaderElector(env("PG_URL", "jdbc:postgresql://localhost:5432/exsim"),
                env("PG_USER", "exsim"), env("PG_PASSWORD", "exsim-dev-only"), shard, nodeId, ttl);
        EngineNode node = new EngineNode(shard, nodeId, env("BOOTSTRAP", "localhost:19092"),
                Integer.parseInt(env("BATCH_MAX_RECORDS", "2048")), Integer.parseInt(env("POLL_MS", "2")), ttl,
                Long.parseLong(env("MAX_LAG_TO_ELECT", "10000")), Integer.parseInt(env("BUFFER_CAPACITY", "200000")),
                Integer.parseInt(env("RETRY_BACKOFF_MS", "5")), Path.of(env("CHAOS_DIR", "/tmp")), elector,
                Boolean.parseBoolean(env("PIPELINE_COMMITS", "false")));
        String snapshotDir = env("SNAPSHOT_DIR", "");
        if (!snapshotDir.isEmpty()) {
            node.snapshots = new SnapshotStore(Path.of(snapshotDir), ordersTopicId(node.bootstrap), shard);
            node.snapshotEveryEvents = Long.parseLong(env("SNAPSHOT_EVERY_EVENTS", "50000"));
            node.snapshotIntervalNanos = Long.parseLong(env("SNAPSHOT_INTERVAL_MS", "30000")) * 1_000_000L;
        }
        StatusServer server = new StatusServer(Integer.parseInt(env("STATUS_PORT", "9100")), node.status);
        try {
            node.run();
        } finally {
            server.close();
        }
    }

    /** Kafka topic id of {@code orders}: changes whenever the topic is recreated. */
    static String ordersTopicId(String bootstrap) throws Exception {
        Properties p = new Properties();
        p.put(org.apache.kafka.clients.admin.AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (org.apache.kafka.clients.admin.Admin admin = org.apache.kafka.clients.admin.Admin.create(p)) {
            return admin.describeTopics(List.of(Topics.ORDERS)).allTopicNames().get(60, java.util.concurrent.TimeUnit.SECONDS)
                    .get(Topics.ORDERS).topicId().toString();
        }
    }

    static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }

    String groupId() {
        return "engine-shard-" + shard;
    }

    // ---- Main loop ---------------------------------------------------------------------

    void run() {
        orders = new KafkaConsumer<>(consumerProps(true));
        watcher = new KafkaConsumer<>(consumerProps(false));
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.set(false);
            orders.wakeup();
            try {
                main.join(5_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));
        startNanos = System.nanoTime();
        try {
            if (snapshots != null) {
                snapshots.loadLatest().ifPresent(e -> {
                    processor = new ShardProcessor(shard, e);
                    restoredFrom = e.lastOffset();
                    lastSnapshotOffset = restoredFrom;
                });
            }
            orders.assign(List.of(ordersTp));
            watcher.assign(List.of(execTp));
            watcher.seekToEnd(List.of(execTp));
            publishedUpTo = committedOffsetWithRetry() - 1;
            if (restoredFrom >= 0) {
                orders.seek(ordersTp, restoredFrom + 1);
            } else {
                orders.seekToBeginning(List.of(ordersTp));
            }
            lastSnapshotNanos = System.nanoTime();
            log.info("node {} for shard {} starting as STANDBY; {}; published up to {}{}", nodeId, shard,
                    restoredFrom >= 0 ? "restored from snapshot at offset " + restoredFrom : "replaying from offset 0",
                    publishedUpTo, pipelineCommits ? "; pipelined commits" : "");

            long lastStatus = 0;
            long lastLog = System.nanoTime();
            while (running.get()) {
                pollOrders();
                pollWatcher();
                verifyCheckpoints();
                if (role == Role.STANDBY) {
                    buffer.trimTo(publishedUpTo);
                    flowControl();
                    maybeStandForElection();
                } else {
                    maintainLease();
                }
                trackRecovery();
                maybeSnapshot();
                long now = System.nanoTime();
                if (now - lastStatus > 1_000_000_000L) {
                    publishStatus();
                    lastStatus = now;
                }
                if (now - lastLog > 10_000_000_000L) {
                    log.info("{} shard {}: last offset {}, published up to {}, buffer {}, verified {}, divergence {}",
                            role, shard, processor.engine().lastOffset(), publishedUpTo, buffer.size(), verified,
                            divergence);
                    lastLog = now;
                }
            }
        } catch (WakeupException e) {
            // shutting down
        } finally {
            if (role == Role.PRIMARY) {
                awaitInFlight();
            }
            if (role == Role.PRIMARY) {
                elector.release();
            }
            if (publisher != null) {
                publisher.close();
            }
            if (committer != null) {
                committer.shutdownNow();
            }
            orders.close();
            watcher.close();
            elector.close();
            log.info("node {} stopped as {} at offset {}", nodeId, role, processor.engine().lastOffset());
        }
    }

    private void pollOrders() {
        List<ShardProcessor.Entry> batch = new ArrayList<>();
        ConsumerRecords<byte[], byte[]> polled = orders.poll(pollTimeout);
        if (!polled.isEmpty()) {
            processor.polledAt(ShardProcessor.epochNanos());
        }
        for (ConsumerRecord<byte[], byte[]> rec : polled.records(ordersTp)) {
            if (role == Role.PRIMARY) {
                if (rec.offset() < resumeAt) {
                    processor.replay(rec); // catching up to C after promotion: already published
                    continue;
                }
                batch.add(processor.apply(rec));
                if (batch.size() == batchMaxRecords) {
                    publishBatch(batch);
                    batch = new ArrayList<>();
                }
            } else if (rec.offset() <= publishedUpTo) {
                processor.replay(rec); // discard at apply time: already published
            } else {
                buffer.add(processor.apply(rec));
            }
        }
        if (!batch.isEmpty()) {
            if (role == Role.PRIMARY) {
                publishBatch(batch);
            } else {
                batch.forEach(buffer::add);
            }
        }
    }

    /** Records how long a cold start took to catch up with the log. */
    private void trackRecovery() {
        if (recoveryMs >= 0) {
            return;
        }
        OptionalLong lag = orders.currentLag(ordersTp);
        if (lag.isPresent() && lag.getAsLong() <= 100) {
            recoveryMs = (System.nanoTime() - startNanos) / 1_000_000;
            log.info("caught up after {} ms ({}; now at offset {})", recoveryMs,
                    restoredFrom >= 0 ? "from snapshot at offset " + restoredFrom : "full replay",
                    processor.engine().lastOffset());
        }
    }

    /**
     * Every N events or T seconds. The standby writes snapshots; the primary only writes one
     * when no node has written for twice the interval (no standby running).
     */
    private void maybeSnapshot() {
        if (snapshots == null) {
            return;
        }
        long applied = processor.engine().lastOffset();
        long events = applied - lastSnapshotOffset;
        long now = System.nanoTime();
        boolean due = events >= snapshotEveryEvents || (events > 0 && now - lastSnapshotNanos > snapshotIntervalNanos);
        if (applied < 0 || !due) {
            return;
        }
        lastSnapshotNanos = now;
        if (role == Role.PRIMARY && snapshots.newestAgeMillis() < 2 * snapshotIntervalNanos / 1_000_000) {
            return; // a standby is taking snapshots
        }
        if (role == Role.PRIMARY && !awaitInFlight()) {
            return; // a snapshot must not cover outputs that were never committed
        }
        try {
            long t0 = System.nanoTime();
            snapshots.write(processor.engine());
            lastSnapshotOffset = applied;
            snapshotsWritten++;
            log.info("snapshot at offset {} written in {} ms", applied, (System.nanoTime() - t0) / 1_000_000);
        } catch (java.io.IOException e) {
            log.warn("snapshot failed: {}", e.toString());
        }
    }

    private void pollWatcher() {
        for (ConsumerRecord<byte[], byte[]> rec : watcher.poll(Duration.ZERO)) {
            ExecRecord er = ExecRecord.decode(rec.value());
            publishedUpTo = Math.max(publishedUpTo, er.srcOffset());
            if (er instanceof ExecRecord.Checkpoint cp) {
                pendingCheckpoints.addLast(cp);
            }
        }
    }

    /** Live primary-versus-standby comparison (plan 5.4). */
    private void verifyCheckpoints() {
        long applied = processor.engine().lastOffset();
        while (!pendingCheckpoints.isEmpty() && pendingCheckpoints.peekFirst().srcOffset() <= applied) {
            ExecRecord.Checkpoint cp = pendingCheckpoints.pollFirst();
            Long mine = processor.history().get(cp.srcOffset());
            if (mine == null) {
                unverifiable++;
            } else if (mine != cp.chain()) {
                divergence++;
                log.error("HASH DIVERGENCE at offset {}: published {} vs ours {}", cp.srcOffset(),
                        Long.toHexString(cp.chain()), Long.toHexString(mine));
            } else {
                verified++;
            }
        }
    }

    private void flowControl() {
        if (!ordersPaused && buffer.full()) {
            orders.pause(List.of(ordersTp));
            ordersPaused = true;
            log.warn("standby buffer full ({} entries): pausing orders consumption", buffer.size());
        } else if (ordersPaused && buffer.belowHalf()) {
            orders.resume(List.of(ordersTp));
            ordersPaused = false;
        }
    }

    // ---- Election, promotion, step-down -----------------------------------------------

    private void maybeStandForElection() {
        long now = System.nanoTime();
        if (now < nextLeaseAttempt) {
            return;
        }
        nextLeaseAttempt = now + leaseTtlMillis * 1_000_000L / 3;
        OptionalLong lag = orders.currentLag(ordersTp);
        boolean caughtUp = lag.isPresent() && lag.getAsLong() <= maxLagToElect;
        // A full buffer means nobody is publishing; waiting to catch up would deadlock.
        if (!caughtUp && !buffer.full()) {
            return; // far behind: winning now would stall the shard
        }
        if (elector.tryAcquire()) {
            promote();
        }
    }

    private void maintainLease() {
        if (inFlight != null) {
            if (!inFlight.done().isDone()) {
                return; // renew only between commits, as the serial loop does
            }
            if (!awaitInFlight()) {
                return;
            }
        }
        long now = System.nanoTime();
        if (now >= nextLeaseAttempt) {
            nextLeaseAttempt = now + leaseTtlMillis * 1_000_000L / 3;
            if (!elector.tryAcquire() && !elector.held()) {
                stepDown("lease lost", List.of());
                return;
            }
        }
        if (!elector.held() && !elector.tryAcquire()) {
            stepDown("lease expired", List.of());
        }
    }

    /** Promotion protocol, plan section 5.3. */
    private void promote() {
        Publisher p = new Publisher(producerProps(), ordersTp, group, chaosDir);
        long committed;
        try {
            p.init(); // step 2: fence every older producer, abort its open transaction
            committed = committedOffset(); // step 3: C = next offset to process
        } catch (KafkaException e) {
            log.warn("promotion aborted: {}", e.toString());
            p.close();
            return;
        }
        long lastApplied = processor.engine().lastOffset(); // X
        Promotion.Plan plan = Promotion.plan(committed, lastApplied, buffer.snapshot());
        publisher = p;
        role = Role.PRIMARY;
        resumeAt = plan.resumeAt();
        if (ordersPaused) { // a full standby buffer paused consumption; the primary must consume
            orders.resume(List.of(ordersTp));
            ordersPaused = false;
        }
        // Step 4: outputs for C..X from the buffer, in batch-sized transactions.
        List<ShardProcessor.Entry> toPublish = plan.toPublish();
        for (int i = 0; i < toPublish.size(); i += batchMaxRecords) {
            publishBatch(toPublish.subList(i, Math.min(toPublish.size(), i + batchMaxRecords)));
            if (role != Role.PRIMARY) {
                return;
            }
        }
        if (!awaitInFlight()) {
            return;
        }
        buffer.clear();
        promotions++;
        lastPromotionEpochMs = System.currentTimeMillis();
        log.info("PROMOTED to PRIMARY: committed C={}, applied X={}, published {} buffered entries, resume at {}",
                committed, lastApplied, plan.toPublish().size(), resumeAt);
    }

    private void publishBatch(List<ShardProcessor.Entry> entries) {
        if (pipelineCommits) {
            publishPipelined(entries);
            return;
        }
        // A long promotion or transaction can outlast the lease's local validity: renew before
        // giving up. Safe either way: if another node holds the lease, renewal fails, and if a
        // newer producer exists, Kafka fences this one.
        if (!elector.held() && !elector.tryAcquire()) {
            stepDown("lease expired before publish", entries);
            return;
        }
        ShardProcessor.Entry last = entries.get(entries.size() - 1);
        long t0 = System.nanoTime();
        try {
            publisher.publish(entries, processor.checkpoint(last.srcOffset(), last.chain()), last.srcOffset() + 1,
                    this::keepLeaseDuringPublish);
            txnNanos += System.nanoTime() - t0;
            txnCount++;
        } catch (KafkaException e) {
            boolean wasFenced = Publisher.isFenced(e);
            if (wasFenced) {
                fenced++;
            }
            stepDown(wasFenced ? "FENCED by a newer primary" : "publish failed: " + e, entries);
        }
    }

    /**
     * Pipelined publish: wait for the previous transaction, renew the lease if due (nothing is
     * in flight at that point), then hand this batch to the commit thread and return to
     * polling. A failure of the previous transaction steps down with both batches unpublished.
     */
    private void publishPipelined(List<ShardProcessor.Entry> entries) {
        if (!awaitInFlight()) {
            bufferUnpublished(entries);
            return;
        }
        long now = System.nanoTime();
        if (now >= nextLeaseAttempt) {
            nextLeaseAttempt = now + leaseTtlMillis * 1_000_000L / 3;
            elector.tryAcquire();
        }
        if (!elector.held() && !elector.tryAcquire()) {
            stepDown("lease expired before publish", entries);
            return;
        }
        ShardProcessor.Entry last = entries.get(entries.size() - 1);
        var checkpoint = processor.checkpoint(last.srcOffset(), last.chain());
        long nextOffset = last.srcOffset() + 1;
        Publisher p = publisher;
        long t0 = System.nanoTime();
        inFlight = new InFlight(entries, committer.submit(() -> {
            p.publish(entries, checkpoint, nextOffset, this::keepLeaseDuringPublish);
            return null;
        }), t0);
    }

    /**
     * Waits for the transaction in flight, if any. Returns true if there was none or it
     * committed; on failure, steps down with its outputs moved to the buffer and returns false.
     */
    private boolean awaitInFlight() {
        if (inFlight == null) {
            return true;
        }
        InFlight f = inFlight;
        inFlight = null;
        try {
            f.done().get();
            txnNanos += System.nanoTime() - f.startNanos();
            txnCount++;
            return true;
        } catch (java.util.concurrent.ExecutionException e) {
            Throwable cause = e.getCause();
            if (!(cause instanceof KafkaException)) {
                throw new IllegalStateException("commit thread failed", cause); // as the serial loop would
            }
            boolean wasFenced = Publisher.isFenced(cause);
            if (wasFenced) {
                fenced++;
            }
            stepDown(wasFenced ? "FENCED by a newer primary" : "publish failed: " + cause, f.entries());
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            stepDown("interrupted while committing", f.entries());
            return false;
        }
    }

    /**
     * Called by the publisher between chunks of a large transaction. Renews at the same
     * cadence as the main loop. Safe for the same reason as the renewal in publishBatch:
     * the database decides who holds the lease, and Kafka fencing decides who can commit.
     */
    private boolean keepLeaseDuringPublish() {
        long now = System.nanoTime();
        if (now >= nextLeaseAttempt) {
            nextLeaseAttempt = now + leaseTtlMillis * 1_000_000L / 3;
            if (elector.tryAcquire()) {
                return true;
            }
        }
        return elector.held();
    }

    private void stepDown(String reason, List<ShardProcessor.Entry> unpublished) {
        if (inFlight != null) { // let the commit thread finish with the producer before closing it
            InFlight f = inFlight;
            inFlight = null;
            try {
                f.done().get();
                txnNanos += System.nanoTime() - f.startNanos();
                txnCount++;
            } catch (java.util.concurrent.ExecutionException e) {
                bufferUnpublished(f.entries());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                bufferUnpublished(f.entries());
            }
        }
        log.warn("stepping down to STANDBY: {}", reason);
        if (publisher != null) {
            publisher.close();
            publisher = null;
        }
        role = Role.STANDBY;
        stepDowns++;
        bufferUnpublished(unpublished);
        try {
            publishedUpTo = Math.max(publishedUpTo, committedOffset() - 1);
        } catch (KafkaException e) {
            log.warn("could not refresh committed offset: {}", e.toString());
        }
        nextLeaseAttempt = System.nanoTime() + leaseTtlMillis * 1_000_000L / 3;
    }

    /** Outputs that were never committed go to the standby buffer, in offset order, once each. */
    private void bufferUnpublished(List<ShardProcessor.Entry> unpublished) {
        for (ShardProcessor.Entry e : unpublished) {
            if (e.srcOffset() > buffer.lastOffset()) {
                buffer.add(e);
            }
        }
    }

    /**
     * The consumer uses assign() and never joins its group, so there is no live group metadata
     * to pass to sendOffsetsToTransaction. The group-id-only form is the documented choice for
     * that case; Kafka 4.2 marks the constructor for removal without a replacement yet.
     */
    @SuppressWarnings("removal")
    private static ConsumerGroupMetadata groupMetadata(String groupId) {
        return new ConsumerGroupMetadata(groupId);
    }

    /**
     * Startup read of the committed offset. A broker restart or coordinator move can make one
     * attempt time out; the node keeps trying instead of exiting.
     */
    private long committedOffsetWithRetry() {
        for (int attempt = 1; ; attempt++) {
            try {
                return committedOffset();
            } catch (org.apache.kafka.common.errors.TimeoutException e) {
                log.warn("committed offset not available yet (attempt {}): {}", attempt, e.toString());
            }
        }
    }

    private long committedOffset() {
        OffsetAndMetadata c = orders.committed(Set.of(ordersTp)).get(ordersTp);
        return c == null ? 0 : c.offset();
    }

    // ---- Status ------------------------------------------------------------------------

    private void publishStatus() {
        OptionalLong lag = orders.currentLag(ordersTp);
        status.set(new Status(shard, nodeId, role.name(), elector.held(), processor.engine().lastOffset(),
                processor.engine().chainValue(), processor.engine().stateDigest(), publishedUpTo,
                lag.isPresent() ? lag.getAsLong() : -1, buffer.size(), divergence, verified, unverifiable, promotions,
                stepDowns, fenced, lastPromotionEpochMs, txnCount, txnCount == 0 ? 0 : txnNanos / 1e6 / txnCount,
                restoredFrom, recoveryMs, snapshotsWritten, processor.endOfDayDigest()));
    }

    // ---- Kafka configuration -------------------------------------------------------------

    private Properties consumerProps(boolean ordersConsumer) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        if (ordersConsumer) {
            // Same group as every node of this shard; nodes only assign(), never subscribe(),
            // so there is no rebalance. The group just holds the committed offset.
            p.put(ConsumerConfig.GROUP_ID_CONFIG, groupId());
            p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Integer.toString(Math.max(batchMaxRecords, 500)));
        }
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "5");
        p.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return p;
    }

    private Properties producerProps() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, groupId());
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        p.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, "10000");
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000");
        // Back-to-back transactions: the next transaction's first request often meets
        // CONCURRENT_TRANSACTIONS while the previous commit's markers are still being
        // written. With the 100 ms default backoff that capped each shard near 8 commits/s.
        p.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, Integer.toString(retryBackoffMs));
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return p;
    }
}

package exsim.gateway;

import exsim.protocol.RiskLimits;
import exsim.protocol.ShardMap;
import exsim.risk.RiskBook;
import exsim.protocol.WireCodec;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.timeout.IdleStateHandler;
import java.nio.ByteOrder;
import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Order gateway: binary TCP sessions in, {@code orders} records out, exec reports back. */
public final class GatewayServer {
    private static final Logger log = LoggerFactory.getLogger(GatewayServer.class);

    private GatewayServer() {
    }

    static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }

    /** Frame decoder for the {@code u16 little-endian length | body} framing. */
    static LengthFieldBasedFrameDecoder frameDecoder() {
        return new LengthFieldBasedFrameDecoder(ByteOrder.LITTLE_ENDIAN, WireCodec.MAX_FRAME + 2, 0, 2, 0, 2, true);
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = env("BOOTSTRAP", "localhost:19092");
        int port = Integer.parseInt(env("PORT", "7001"));
        ShardMap shardMap = new ShardMap(Integer.parseInt(env("SHARDS", "2")));

        RiskBook risk = new RiskBook(RiskLimits.REPLAY_PROFILE);
        LimitsConsumer limits = new LimitsConsumer(bootstrap, risk);
        Thread limitsThread = new Thread(limits, "risk-limits");
        limitsThread.setDaemon(true);
        limitsThread.start();
        if (!limits.awaitCaughtUp(Duration.ofSeconds(60))) {
            log.warn("risk limits not loaded within 60 s; starting with defaults");
        }

        KafkaOrderLog orderLog = new KafkaOrderLog(bootstrap);
        orderLog.warmUp(Duration.ofSeconds(60));
        KafkaReportRouter router = new KafkaReportRouter(bootstrap, risk,
                Long.parseLong(env("RESUME_READING_BELOW", "5000")));
        Thread routerThread = new Thread(router, "report-router");
        routerThread.start();
        ConcurrentMap<Long, Session> sessions = new ConcurrentHashMap<>();

        String gatewayId = env("GATEWAY_ID", "gateway") + "-" + java.util.UUID.randomUUID().toString().substring(0, 8);
        long ownershipTtl = Long.parseLong(env("OWNERSHIP_TTL_MS", "3000"));
        String pgUrl = env("PG_URL", "");
        AccountOwnership ownership = pgUrl.isEmpty() ? null
                : new AccountOwnership(pgUrl, env("PG_USER", "exsim"), env("PG_PASSWORD", "exsim-dev-only"), gatewayId,
                ownershipTtl);
        String riskUrl = env("RISK_SERVICE_URL", "");
        RiskSnapshotClient riskClient = riskUrl.isEmpty() ? null : new RiskSnapshotClient(riskUrl);
        GatewayMetrics metrics = new GatewayMetrics();
        metrics.serve(Integer.parseInt(env("METRICS_PORT", "9200")), gatewayId, () -> java.util.Map.of(
                "sessions", (long) sessions.size(),
                "owned_accounts", ownership == null ? sessions.size() : (long) ownership.ownedCount(),
                "outstanding_orders", sessions.values().stream().mapToLong(x -> x.outstanding.get()).sum(),
                "paused_sessions", sessions.values().stream().filter(Session::paused).count()));
        if (ownership != null) {
            java.util.concurrent.ScheduledExecutorService renewer =
                    java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
                        Thread t = new Thread(r, "ownership-renew");
                        t.setDaemon(true);
                        return t;
                    });
            renewer.scheduleWithFixedDelay(() -> ownership.renew(account -> {
                metrics.accountsLost.incrementAndGet();
                log.warn("lost ownership of account {}: disconnecting its session", account);
                Session s = sessions.get(account);
                if (s != null) {
                    s.channel.close();
                }
                router.forgetAccount(account);
            }), ownershipTtl / 3, ownershipTtl / 3, java.util.concurrent.TimeUnit.MILLISECONDS);
        }
        GatewayContext context = new GatewayContext(sessions, orderLog, router, shardMap, risk, ownership, riskClient,
                metrics, java.util.concurrent.Executors.newCachedThreadPool(r -> {
                    Thread t = new Thread(r, "logon");
                    t.setDaemon(true);
                    return t;
                }), ownershipTtl + 2_000, Long.parseLong(env("MAX_OUTSTANDING", "10000")));

        EventLoopGroup boss = new NioEventLoopGroup(1);
        EventLoopGroup workers = new NioEventLoopGroup();
        try {
            ServerBootstrap b = new ServerBootstrap()
                    .group(boss, workers)
                    .channel(NioServerSocketChannel.class)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ch.pipeline().addLast(
                                    new IdleStateHandler(3, 1, 0),
                                    frameDecoder(),
                                    new GatewayHandler(context));
                        }
                    });
            Channel server = b.bind(port).sync().channel();
            log.info("gateway {} listening on {} with {} shards", gatewayId, port, shardMap.shards());
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                server.close();
                router.stop();
            }));
            server.closeFuture().sync();
        } finally {
            workers.shutdownGracefully();
            boss.shutdownGracefully();
            router.stop();
            orderLog.close();
        }
    }
}

package exsim.gateway;

import exsim.protocol.ShardMap;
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

    public static void main(String[] args) throws InterruptedException {
        String bootstrap = env("BOOTSTRAP", "localhost:19092");
        int port = Integer.parseInt(env("PORT", "7001"));
        ShardMap shardMap = new ShardMap(Integer.parseInt(env("SHARDS", "2")));

        KafkaOrderLog orderLog = new KafkaOrderLog(bootstrap);
        orderLog.warmUp(Duration.ofSeconds(60));
        KafkaReportRouter router = new KafkaReportRouter(bootstrap);
        Thread routerThread = new Thread(router, "report-router");
        routerThread.start();
        ConcurrentMap<Long, Session> sessions = new ConcurrentHashMap<>();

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
                                    new GatewayHandler(sessions, orderLog, router, shardMap));
                        }
                    });
            Channel server = b.bind(port).sync().channel();
            log.info("gateway listening on {} with {} shards", port, shardMap.shards());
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

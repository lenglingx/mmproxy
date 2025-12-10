package com.imddy.mmproxy.server;

import com.imddy.mmproxy.common.ProxyMessageCodec;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.handler.timeout.IdleStateHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * 代理服务器
 */
public class ProxyServer {
    private static final Logger logger = LoggerFactory.getLogger(ProxyServer.class);

    private final int port;
    private final String token;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;

    public ProxyServer(int port, String token) {
        this.port = port;
        this.token = token;
    }

    public void start() throws Exception {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, 128)
                    .childOption(ChannelOption.SO_KEEPALIVE, true)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) throws Exception {
                            ChannelPipeline pipeline = ch.pipeline();

                            // 心跳检测
                            pipeline.addLast(new IdleStateHandler(60, 30, 0, TimeUnit.SECONDS));

                            // 粘包拆包处理
                            pipeline.addLast(new LengthFieldBasedFrameDecoder(1024 * 1024, 0, 4, 0, 4));
                            pipeline.addLast(new LengthFieldPrepender(4));

                            // 消息编解码
                            pipeline.addLast(new ProxyMessageCodec());

                            // 业务处理
                            pipeline.addLast(new ProxyServerHandler(token));
                        }
                    });

            ChannelFuture future = bootstrap.bind(port).sync();
            logger.info("代理服务器启动成功，监听端口: {}", port);

            future.channel().closeFuture().sync();
        } finally {
            shutdown();
        }
    }

    public void shutdown() {
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        logger.info("代理服务器已关闭");
    }

    public static void main(String[] args) {
        int port = 8888;
        String token = "token123456";

        // 从命令行参数读取配置
        if (args.length >= 1) {
            port = Integer.parseInt(args[0]);
        }
        if (args.length >= 2) {
            token = args[1];
        }

        logger.info("启动代理服务器，端口: {}, Token: {}", port, token);

        ProxyServer server = new ProxyServer(port, token);
        try {
            server.start();
        } catch (Exception e) {
            logger.error("服务器启动失败", e);
        }
    }
}
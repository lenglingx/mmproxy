package com.imddy.mmproxy.client;


import com.imddy.mmproxy.common.ProxyMessage;
import com.imddy.mmproxy.common.ProxyMessageCodec;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.handler.timeout.IdleStateHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * 代理客户端
 */
public class ProxyClient {

    private static final Logger logger = LoggerFactory.getLogger(ProxyClient.class);

    private final String serverHost;
    private final int serverPort;
    private final String token;
    private final int localPort;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;
    private ProxyClientHandler clientHandler;

    public ProxyClient(String serverHost, int serverPort, String token, int localPort) {
        this.serverHost = serverHost;
        this.serverPort = serverPort;
        this.token = token;
        this.localPort = localPort;
    }

    public void start() throws Exception {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        try {
            // 1. 连接到代理服务器
            connectToServer();

            // 2. 启动本地SOCKS5代理服务器
            startLocalProxy();

        } catch (Exception e) {
            shutdown();
            throw e;
        }
    }

    /**
     * 连接到代理服务器
     */
    private void connectToServer() throws Exception {
        clientHandler = new ProxyClientHandler(token);

        Bootstrap bootstrap = new Bootstrap();
        bootstrap.group(workerGroup)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .option(ChannelOption.TCP_NODELAY, true)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) throws Exception {
                        ChannelPipeline pipeline = ch.pipeline();

                        // 心跳检测
                        pipeline.addLast(new IdleStateHandler(0, 20, 0, TimeUnit.SECONDS));

                        // 粘包拆包处理
                        pipeline.addLast(new LengthFieldBasedFrameDecoder(1024 * 1024, 0, 4, 0, 4));
                        pipeline.addLast(new LengthFieldPrepender(4));

                        // 消息编解码
                        pipeline.addLast(new ProxyMessageCodec());

                        // 业务处理
                        pipeline.addLast(clientHandler);
                    }
                });

        ChannelFuture future = bootstrap.connect(serverHost, serverPort).sync();
        serverChannel = future.channel();
        logger.info("连接到代理服务器成功: {}:{}", serverHost, serverPort);

        // 发送认证消息
        ProxyMessage authMsg = new ProxyMessage(ProxyMessage.TYPE_AUTH);
        authMsg.setToken(token);
        serverChannel.writeAndFlush(authMsg);
    }

    /**
     * 启动本地代理服务器
     */
    private void startLocalProxy() throws Exception {
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 128)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) throws Exception {
                        ch.pipeline().addLast(new LocalProxyHandler(serverChannel, clientHandler));
                    }
                });

        ChannelFuture future = bootstrap.bind(localPort).sync();
        logger.info("本地代理服务器启动成功（支持HTTP和SOCKS5），监听端口: {}", localPort);

        future.channel().closeFuture().sync();
    }

    public void shutdown() {
        if (serverChannel != null) {
            serverChannel.close();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        logger.info("代理客户端已关闭");
    }

    public static void main(String[] args) {
        String serverHost = "mmproxy-serverip";  // 替换为你的AWS服务器IP
        int serverPort = 8888;
        String token = "token123456";
        int localPort = 1080;  // 本地SOCKS5代理端口

        // 从命令行参数读取配置
        if (args.length >= 1) {
            serverHost = args[0];
        }
        if (args.length >= 2) {
            serverPort = Integer.parseInt(args[1]);
        }
        if (args.length >= 3) {
            token = args[2];
        }
        if (args.length >= 4) {
            localPort = Integer.parseInt(args[3]);
        }

        logger.info("启动代理客户端");
        logger.info("服务器地址: {}:{}", serverHost, serverPort);
        logger.info("本地代理端口: {}", localPort);

        ProxyClient client = new ProxyClient(serverHost, serverPort, token, localPort);
        try {
            client.start();
        } catch (Exception e) {
            logger.error("客户端启动失败", e);
        }
    }
}
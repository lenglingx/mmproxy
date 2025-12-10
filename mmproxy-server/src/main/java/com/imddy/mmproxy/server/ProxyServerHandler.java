package com.imddy.mmproxy.server;


import com.imddy.mmproxy.common.ProxyMessage;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 代理服务器处理器
 */
public class ProxyServerHandler extends SimpleChannelInboundHandler<ProxyMessage> {

    private static final Logger logger = LoggerFactory.getLogger(ProxyServerHandler.class);

    private final String token;
    private boolean authenticated = false;
    private Channel clientChannel; // 客户端连接

    // 存储所有的目标连接：channelId -> 目标Channel
    private final Map<String, Channel> targetChannels = new ConcurrentHashMap<>();

    public ProxyServerHandler(String token) {
        this.token = token;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        clientChannel = ctx.channel();
        logger.info("客户端连接: {}", ctx.channel().remoteAddress());
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ProxyMessage msg) throws Exception {
        switch (msg.getType()) {
            case ProxyMessage.TYPE_AUTH:
                handleAuth(ctx, msg);
                break;
            case ProxyMessage.TYPE_HEARTBEAT:
                handleHeartbeat(ctx, msg);
                break;
            case ProxyMessage.TYPE_CONNECT:
                handleConnect(ctx, msg);
                break;
            case ProxyMessage.TYPE_DATA:
                handleData(ctx, msg);
                break;
            case ProxyMessage.TYPE_DISCONNECT:
                handleDisconnect(ctx, msg);
                break;
            default:
                logger.warn("未知消息类型: {}", msg.getType());
        }
    }

    /**
     * 处理认证
     */
    private void handleAuth(ChannelHandlerContext ctx, ProxyMessage msg) {
        if (token.equals(msg.getToken())) {
            authenticated = true;
            logger.info("客户端认证成功: {}", ctx.channel().remoteAddress());

            ProxyMessage response = new ProxyMessage(ProxyMessage.TYPE_AUTH);
            ctx.writeAndFlush(response);
        } else {
            logger.warn("客户端认证失败: {}", ctx.channel().remoteAddress());
            ctx.close();
        }
    }

    /**
     * 处理心跳
     */
    private void handleHeartbeat(ChannelHandlerContext ctx, ProxyMessage msg) {
        logger.debug("收到心跳: {}", ctx.channel().remoteAddress());
        ProxyMessage response = new ProxyMessage(ProxyMessage.TYPE_HEARTBEAT);
        ctx.writeAndFlush(response);
    }

    /**
     * 处理连接请求
     */
    private void handleConnect(ChannelHandlerContext ctx, ProxyMessage msg) {
        if (!authenticated) {
            logger.warn("未认证的连接请求");
            return;
        }

        String channelId = msg.getChannelId();
        String host = msg.getHost();
        int port = msg.getPort();

        logger.info("连接请求: channelId={}, host={}, port={}", channelId, host, port);

        // 连接到目标服务器
        Bootstrap bootstrap = new Bootstrap();
        bootstrap.group(ctx.channel().eventLoop())
                .channel(NioSocketChannel.class)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .option(ChannelOption.TCP_NODELAY, true)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) throws Exception {
                        ch.pipeline().addLast(new TargetServerHandler(clientChannel, channelId));
                    }
                });

        ChannelFuture future = bootstrap.connect(host, port);
        future.addListener((ChannelFutureListener) f -> {
            if (f.isSuccess()) {
                logger.info("连接目标服务器成功: {}:{}, channelId={}", host, port, channelId);
                targetChannels.put(channelId, f.channel());

                // 发送连接成功消息
                ProxyMessage response = new ProxyMessage(ProxyMessage.TYPE_CONNECT_SUCCESS);
                response.setChannelId(channelId);
                ctx.writeAndFlush(response).addListener(future1 -> {
                    if (future1.isSuccess()) {
                        logger.debug("CONNECT_SUCCESS消息已发送: channelId={}", channelId);
                    } else {
                        logger.error("发送CONNECT_SUCCESS消息失败: channelId={}", channelId, future1.cause());
                    }
                });
            } else {
                logger.error("连接目标服务器失败: {}:{}, channelId={}", host, port, channelId, f.cause());

                // 发送连接失败消息
                ProxyMessage response = new ProxyMessage(ProxyMessage.TYPE_CONNECT_FAILURE);
                response.setChannelId(channelId);
                ctx.writeAndFlush(response);
            }
        });
    }

    /**
     * 处理数据传输
     */
    private void handleData(ChannelHandlerContext ctx, ProxyMessage msg) {
        String channelId = msg.getChannelId();
        Channel targetChannel = targetChannels.get(channelId);

        if (targetChannel != null && targetChannel.isActive()) {
            ByteBuf buf = Unpooled.wrappedBuffer(msg.getData());
            targetChannel.writeAndFlush(buf);
            logger.debug("转发数据到目标服务器: channelId={}, length={}", channelId, msg.getData().length);
        } else {
            logger.warn("目标通道不存在或已关闭: channelId={}", channelId);
        }
    }

    /**
     * 处理断开连接
     */
    private void handleDisconnect(ChannelHandlerContext ctx, ProxyMessage msg) {
        String channelId = msg.getChannelId();
        Channel targetChannel = targetChannels.remove(channelId);

        if (targetChannel != null) {
            targetChannel.close();
            logger.info("关闭目标连接: channelId={}", channelId);
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent) {
            IdleStateEvent event = (IdleStateEvent) evt;
            if (event.state() == IdleState.READER_IDLE) {
                logger.warn("客户端超时未发送数据，关闭连接: {}", ctx.channel().remoteAddress());
                ctx.close();
            }
        }
        super.userEventTriggered(ctx, evt);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        logger.info("客户端断开连接: {}", ctx.channel().remoteAddress());

        // 关闭所有目标连接
        for (Channel channel : targetChannels.values()) {
            if (channel.isActive()) {
                channel.close();
            }
        }
        targetChannels.clear();

        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        logger.error("发生异常: {}", ctx.channel().remoteAddress(), cause);
        ctx.close();
    }

    /**
     * 目标服务器处理器
     */
    private static class TargetServerHandler extends ChannelInboundHandlerAdapter {

        private final Channel clientChannel;
        private final String channelId;

        public TargetServerHandler(Channel clientChannel, String channelId) {
            this.clientChannel = clientChannel;
            this.channelId = channelId;
        }

        @Override
        public void channelActive(ChannelHandlerContext ctx) throws Exception {
            logger.info("目标服务器连接已建立: channelId={}", channelId);
            super.channelActive(ctx);
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            ByteBuf buf = (ByteBuf) msg;
            try {
                byte[] data = new byte[buf.readableBytes()];
                buf.readBytes(data);

                logger.debug("从目标服务器接收数据: channelId={}, length={}", channelId, data.length);

                // 将数据发送回客户端
                ProxyMessage response = new ProxyMessage(ProxyMessage.TYPE_DATA);
                response.setChannelId(channelId);
                response.setData(data);

                if (clientChannel.isActive()) {
                    clientChannel.writeAndFlush(response);
                    logger.debug("数据已转发到客户端: channelId={}, length={}", channelId, data.length);
                } else {
                    logger.warn("客户端通道已关闭，无法转发数据: channelId={}", channelId);
                }
            } finally {
                buf.release();
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) throws Exception {
            logger.info("目标服务器断开连接: channelId={}", channelId);

            // 通知客户端断开连接
            if (clientChannel.isActive()) {
                ProxyMessage msg = new ProxyMessage(ProxyMessage.TYPE_DISCONNECT);
                msg.setChannelId(channelId);
                clientChannel.writeAndFlush(msg);
            }

            super.channelInactive(ctx);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
            logger.error("目标服务器异常: channelId={}", channelId, cause);
            ctx.close();
        }
    }
}
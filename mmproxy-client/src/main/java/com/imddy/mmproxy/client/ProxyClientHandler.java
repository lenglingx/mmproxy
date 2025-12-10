package com.imddy.mmproxy.client;

import com.imddy.mmproxy.common.ProxyMessage;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.AttributeKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 代理客户端处理器
 */
public class ProxyClientHandler extends SimpleChannelInboundHandler<ProxyMessage> {

    private static final Logger logger = LoggerFactory.getLogger(ProxyClientHandler.class);

    private final String token;
    private boolean authenticated = false;

    // 存储本地连接：channelId -> 本地Channel
    private final Map<String, Channel> localChannels = new ConcurrentHashMap<>();

    public ProxyClientHandler(String token) {
        this.token = token;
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
            case ProxyMessage.TYPE_CONNECT_SUCCESS:
                handleConnectSuccess(ctx, msg);
                break;
            case ProxyMessage.TYPE_CONNECT_FAILURE:
                handleConnectFailure(ctx, msg);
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

    private void handleAuth(ChannelHandlerContext ctx, ProxyMessage msg) {
        authenticated = true;
        logger.info("服务器认证成功");
    }

    private void handleHeartbeat(ChannelHandlerContext ctx, ProxyMessage msg) {
        logger.debug("收到心跳响应");
    }

    private void handleConnectSuccess(ChannelHandlerContext ctx, ProxyMessage msg) {
        String channelId = msg.getChannelId();
        Channel localChannel = localChannels.get(channelId);

        if (localChannel != null && localChannel.isActive()) {
            logger.info("连接成功，恢复本地通道读取: channelId={}", channelId);

            // 标记为已连接
            localChannel.attr(LocalProxyHandler.ATTR_CONNECTED).set(true);

            // 发送缓存的数据（用于HTTP代理）
            AttributeKey<byte[]> cachedDataKey = AttributeKey.valueOf("cachedData");
            byte[] cachedData = localChannel.attr(cachedDataKey).getAndSet(null);

            if (cachedData != null && cachedData.length > 0) {
                logger.info("发送缓存的HTTP请求数据: channelId={}, length={}", channelId, cachedData.length);

                // 通过服务器转发缓存的数据
                ProxyMessage dataMsg = new ProxyMessage(ProxyMessage.TYPE_DATA);
                dataMsg.setChannelId(channelId);
                dataMsg.setData(cachedData);
                ctx.writeAndFlush(dataMsg);
            }

            // 恢复自动读取
            localChannel.config().setAutoRead(true);
            localChannel.read();

            logger.debug("本地通道已恢复读取: channelId={}", channelId);
        } else {
            logger.warn("本地通道不存在或已关闭: channelId={}", channelId);
        }
    }

    private void handleConnectFailure(ChannelHandlerContext ctx, ProxyMessage msg) {
        String channelId = msg.getChannelId();
        Channel localChannel = localChannels.remove(channelId);

        if (localChannel != null) {
            logger.warn("连接失败，关闭本地通道: channelId={}", channelId);
            localChannel.close();
        }
    }

    private void handleData(ChannelHandlerContext ctx, ProxyMessage msg) {
        String channelId = msg.getChannelId();
        Channel localChannel = localChannels.get(channelId);

        if (localChannel != null && localChannel.isActive()) {
            localChannel.writeAndFlush(Unpooled.wrappedBuffer(msg.getData()));
            logger.debug("转发数据到本地: channelId={}, length={}", channelId, msg.getData().length);
        } else {
            logger.warn("本地通道不存在或已关闭，丢弃数据: channelId={}", channelId);
        }
    }

    private void handleDisconnect(ChannelHandlerContext ctx, ProxyMessage msg) {
        String channelId = msg.getChannelId();
        Channel localChannel = localChannels.remove(channelId);

        if (localChannel != null) {
            localChannel.close();
            logger.info("关闭本地连接: channelId={}", channelId);
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent) {
            IdleStateEvent event = (IdleStateEvent) evt;
            if (event.state() == IdleState.WRITER_IDLE) {
                // 发送心跳
                ProxyMessage heartbeat = new ProxyMessage(ProxyMessage.TYPE_HEARTBEAT);
                ctx.writeAndFlush(heartbeat);
                logger.debug("发送心跳");
            }
        }
        super.userEventTriggered(ctx, evt);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        logger.warn("与服务器断开连接");

        // 关闭所有本地连接
        for (Channel channel : localChannels.values()) {
            if (channel.isActive()) {
                channel.close();
            }
        }
        localChannels.clear();

        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        logger.error("发生异常", cause);
        ctx.close();
    }

    public void registerLocalChannel(String channelId, Channel channel) {
        localChannels.put(channelId, channel);
        logger.debug("注册本地通道: channelId={}", channelId);
    }

    public void unregisterLocalChannel(String channelId) {
        localChannels.remove(channelId);
        logger.debug("注销本地通道: channelId={}", channelId);
    }

    public boolean isAuthenticated() {
        return authenticated;
    }
}
package com.imddy.mmproxy.client;

import com.imddy.mmproxy.common.ProxyMessage;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.util.AttributeKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * 本地代理处理器 - 支持HTTP和SOCKS5协议
 */
public class LocalProxyHandler extends ChannelInboundHandlerAdapter {

    private static final Logger logger = LoggerFactory.getLogger(LocalProxyHandler.class);

    public static final AttributeKey<Boolean> ATTR_CONNECTED = AttributeKey.valueOf("connected");
    public static final AttributeKey<String> ATTR_CHANNEL_ID = AttributeKey.valueOf("channelId");

    private final Channel serverChannel;
    private final ProxyClientHandler clientHandler;

    private String channelId;
    private State state = State.INIT;
    private ProxyType proxyType = ProxyType.UNKNOWN;

    private enum State {
        INIT,           // 初始状态
        HANDSHAKE,      // 握手阶段（SOCKS5）
        REQUEST,        // 请求阶段（SOCKS5）
        CONNECTED       // 已连接
    }

    private enum ProxyType {
        UNKNOWN,
        HTTP,
        SOCKS5
    }

    public LocalProxyHandler(Channel serverChannel, ProxyClientHandler clientHandler) {
        this.serverChannel = serverChannel;
        this.clientHandler = clientHandler;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        channelId = UUID.randomUUID().toString();
        ctx.channel().attr(ATTR_CHANNEL_ID).set(channelId);
        ctx.channel().attr(ATTR_CONNECTED).set(false);

        clientHandler.registerLocalChannel(channelId, ctx.channel());
        logger.info("本地连接建立: channelId={}, remote={}", channelId, ctx.channel().remoteAddress());
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        ByteBuf buf = (ByteBuf) msg;

        try {
            // 第一次读取时判断协议类型
            if (proxyType == ProxyType.UNKNOWN) {
                if (buf.readableBytes() < 1) {
                    return;
                }

                buf.markReaderIndex();
                byte firstByte = buf.readByte();
                buf.resetReaderIndex();

                // SOCKS5的第一个字节是0x05
                if (firstByte == 0x05) {
                    proxyType = ProxyType.SOCKS5;
                    logger.info("检测到SOCKS5协议: channelId={}", channelId);
                } else {
                    // 否则认为是HTTP协议
                    proxyType = ProxyType.HTTP;
                    logger.info("检测到HTTP协议: channelId={}", channelId);
                }
            }

            // 根据协议类型处理
            if (proxyType == ProxyType.HTTP) {
                handleHttpProxy(ctx, buf);
            } else if (proxyType == ProxyType.SOCKS5) {
                handleSocks5Proxy(ctx, buf);
            }

        } finally {
            buf.release();
        }
    }

    /**
     * 处理HTTP代理
     */
    /**
     * 处理HTTP代理
     */
    private void handleHttpProxy(ChannelHandlerContext ctx, ByteBuf buf) {
        if (state == State.CONNECTED) {
            handleData(ctx, buf);
            return;
        }

        // 标记读取位置
        buf.markReaderIndex();

        // 读取HTTP请求行
        String requestLine = readLine(buf);
        if (requestLine == null) {
            buf.resetReaderIndex();
            return;
        }

        logger.debug("HTTP请求行: {}", requestLine);

        String[] parts = requestLine.split(" ");
        if (parts.length < 3) {
            logger.warn("无效的HTTP请求: {}", requestLine);
            ctx.close();
            return;
        }

        String method = parts[0];
        String uri = parts[1];

        String host;
        int port;

        if ("CONNECT".equalsIgnoreCase(method)) {
            // HTTPS代理 - CONNECT方法
            String[] hostPort = uri.split(":");
            host = hostPort[0];
            port = hostPort.length > 1 ? Integer.parseInt(hostPort[1]) : 443;

            // 跳过所有HTTP头
            skipHttpHeaders(buf);

            logger.info("HTTP CONNECT请求: channelId={}, host={}, port={}", channelId, host, port);

            // 发送连接请求到服务器
            ProxyMessage connectMsg = new ProxyMessage(ProxyMessage.TYPE_CONNECT);
            connectMsg.setChannelId(channelId);
            connectMsg.setHost(host);
            connectMsg.setPort(port);
            serverChannel.writeAndFlush(connectMsg);

            // 发送HTTP 200响应
            String response = "HTTP/1.1 200 Connection Established\r\n\r\n";
            ctx.writeAndFlush(Unpooled.copiedBuffer(response, StandardCharsets.UTF_8));

            state = State.CONNECTED;

            // 暂停读取，等待连接成功
            ctx.channel().config().setAutoRead(false);

        } else {
            // HTTP代理 - GET/POST等方法
            // 需要读取所有HTTP头来找到Host
            StringBuilder requestBuilder = new StringBuilder();
            requestBuilder.append(requestLine).append("\r\n");

            String hostHeader = null;
            while (true) {
                String line = readLine(buf);
                if (line == null) {
                    buf.resetReaderIndex();
                    return;
                }
                if (line.isEmpty()) {
                    requestBuilder.append("\r\n");
                    break;
                }

                requestBuilder.append(line).append("\r\n");

                if (line.toLowerCase().startsWith("host:")) {
                    hostHeader = line.substring(5).trim();
                }
            }

            if (hostHeader == null) {
                logger.warn("HTTP请求缺少Host头");
                ctx.close();
                return;
            }

            String[] hostPort = hostHeader.split(":");
            host = hostPort[0];
            port = hostPort.length > 1 ? Integer.parseInt(hostPort[1]) : 80;

            logger.info("HTTP请求: channelId={}, method={}, host={}, port={}", channelId, method, host, port);

            // 重新构造HTTP请求（去掉代理URL中的host部分）
            String path = uri;
            if (uri.startsWith("http://")) {
                int idx = uri.indexOf('/', 7);
                path = idx > 0 ? uri.substring(idx) : "/";
            }

            // 构造新的请求
            StringBuilder newRequest = new StringBuilder();
            newRequest.append(method).append(" ").append(path).append(" HTTP/1.1\r\n");

            // 复制原始请求头（已经在requestBuilder中）
            String originalHeaders = requestBuilder.toString();
            int firstLineEnd = originalHeaders.indexOf("\r\n");
            if (firstLineEnd > 0) {
                newRequest.append(originalHeaders.substring(firstLineEnd + 2));
            }

            // 如果有请求体，也要包含
            if (buf.isReadable()) {
                byte[] bodyData = new byte[buf.readableBytes()];
                buf.readBytes(bodyData);
                byte[] headerData = newRequest.toString().getBytes(StandardCharsets.UTF_8);
                byte[] fullRequest = new byte[headerData.length + bodyData.length];
                System.arraycopy(headerData, 0, fullRequest, 0, headerData.length);
                System.arraycopy(bodyData, 0, fullRequest, headerData.length, bodyData.length);

                // 缓存完整请求
                ctx.channel().attr(AttributeKey.<byte[]>valueOf("cachedData")).set(fullRequest);
            } else {
                // 只缓存请求头
                ctx.channel().attr(AttributeKey.<byte[]>valueOf("cachedData"))
                        .set(newRequest.toString().getBytes(StandardCharsets.UTF_8));
            }

            // 发送连接请求到服务器
            ProxyMessage connectMsg = new ProxyMessage(ProxyMessage.TYPE_CONNECT);
            connectMsg.setChannelId(channelId);
            connectMsg.setHost(host);
            connectMsg.setPort(port);
            serverChannel.writeAndFlush(connectMsg);

            state = State.CONNECTED;

            // 暂停读取，等待连接成功
            ctx.channel().config().setAutoRead(false);

            logger.debug("已缓存HTTP请求，等待连接成功");
        }
    }

    /**
     * 处理SOCKS5代理
     */
    private void handleSocks5Proxy(ChannelHandlerContext ctx, ByteBuf buf) {
        switch (state) {
            case INIT:
                handleSocks5Handshake(ctx, buf);
                break;
            case HANDSHAKE:
                handleSocks5Request(ctx, buf);
                break;
            case CONNECTED:
                handleData(ctx, buf);
                break;
        }
    }

    /**
     * 处理SOCKS5握手
     */
    private void handleSocks5Handshake(ChannelHandlerContext ctx, ByteBuf buf) {
        if (buf.readableBytes() < 2) {
            return;
        }

        byte version = buf.readByte();
        if (version != 0x05) {
            logger.warn("不支持的SOCKS版本: {}", version);
            ctx.close();
            return;
        }

        int methodCount = buf.readUnsignedByte();
        if (buf.readableBytes() < methodCount) {
            return;
        }
        buf.skipBytes(methodCount);

        // 响应：无需认证
        ByteBuf response = Unpooled.buffer(2);
        response.writeByte(0x05); // SOCKS版本
        response.writeByte(0x00); // 无需认证
        ctx.writeAndFlush(response);

        state = State.HANDSHAKE;
        logger.debug("SOCKS5握手完成: channelId={}", channelId);
    }

    /**
     * 处理SOCKS5连接请求
     */
    private void handleSocks5Request(ChannelHandlerContext ctx, ByteBuf buf) {
        if (buf.readableBytes() < 4) {
            return;
        }

        buf.markReaderIndex();

        byte version = buf.readByte();
        byte cmd = buf.readByte();
        buf.readByte(); // RSV
        byte addressType = buf.readByte();

        if (version != 0x05) {
            ctx.close();
            return;
        }

        if (cmd != 0x01) { // 只支持CONNECT命令
            sendSocks5Response(ctx, (byte) 0x07); // 不支持的命令
            return;
        }

        String host;
        int port;

        try {
            if (addressType == 0x01) { // IPv4
                if (buf.readableBytes() < 6) {
                    buf.resetReaderIndex();
                    return;
                }
                byte[] ipBytes = new byte[4];
                buf.readBytes(ipBytes);
                host = String.format("%d.%d.%d.%d",
                        ipBytes[0] & 0xFF, ipBytes[1] & 0xFF,
                        ipBytes[2] & 0xFF, ipBytes[3] & 0xFF);
            } else if (addressType == 0x03) { // 域名
                int domainLength = buf.readUnsignedByte();
                if (buf.readableBytes() < domainLength + 2) {
                    buf.resetReaderIndex();
                    return;
                }
                byte[] domainBytes = new byte[domainLength];
                buf.readBytes(domainBytes);
                host = new String(domainBytes, StandardCharsets.UTF_8);
            } else if (addressType == 0x04) { // IPv6
                if (buf.readableBytes() < 18) {
                    buf.resetReaderIndex();
                    return;
                }
                byte[] ipBytes = new byte[16];
                buf.readBytes(ipBytes);
                host = formatIPv6(ipBytes);
            } else {
                sendSocks5Response(ctx, (byte) 0x08); // 不支持的地址类型
                return;
            }

            port = buf.readUnsignedShort();

        } catch (Exception e) {
            logger.error("解析SOCKS5请求失败", e);
            ctx.close();
            return;
        }

        logger.info("SOCKS5连接请求: channelId={}, host={}, port={}", channelId, host, port);

        // 发送连接请求到服务器
        ProxyMessage connectMsg = new ProxyMessage(ProxyMessage.TYPE_CONNECT);
        connectMsg.setChannelId(channelId);
        connectMsg.setHost(host);
        connectMsg.setPort(port);
        serverChannel.writeAndFlush(connectMsg);

        // 发送SOCKS5成功响应
        sendSocks5Response(ctx, (byte) 0x00);

        state = State.CONNECTED;

        // 暂停读取，等待连接成功
        ctx.channel().config().setAutoRead(false);
    }

    /**
     * 发送SOCKS5响应
     */
    private void sendSocks5Response(ChannelHandlerContext ctx, byte status) {
        ByteBuf response = Unpooled.buffer();
        response.writeByte(0x05); // SOCKS版本
        response.writeByte(status); // 状态
        response.writeByte(0x00); // RSV
        response.writeByte(0x01); // IPv4
        response.writeInt(0); // 绑定地址
        response.writeShort(0); // 绑定端口
        ctx.writeAndFlush(response);
    }

    /**
     * 处理数据传输
     */
    private void handleData(ChannelHandlerContext ctx, ByteBuf buf) {
        Boolean connected = ctx.channel().attr(ATTR_CONNECTED).get();
        if (connected == null || !connected) {
            // 还未连接成功，暂不处理
            return;
        }

        byte[] data = new byte[buf.readableBytes()];
        buf.readBytes(data);

        // 发送数据到服务器
        ProxyMessage dataMsg = new ProxyMessage(ProxyMessage.TYPE_DATA);
        dataMsg.setChannelId(channelId);
        dataMsg.setData(data);
        serverChannel.writeAndFlush(dataMsg);

        logger.debug("发送数据到服务器: channelId={}, length={}", channelId, data.length);
    }

    /**
     * 读取一行文本（以\r\n结尾）
     */
    private String readLine(ByteBuf buf) {
        buf.markReaderIndex();
        StringBuilder line = new StringBuilder();

        while (buf.isReadable()) {
            char c = (char) buf.readByte();
            if (c == '\r') {
                if (buf.isReadable() && buf.getByte(buf.readerIndex()) == '\n') {
                    buf.readByte(); // 跳过\n
                    return line.toString();
                }
            }
            line.append(c);
        }

        buf.resetReaderIndex();
        return null;
    }

    /**
     * 跳过HTTP头
     */
    private void skipHttpHeaders(ByteBuf buf) {
        while (buf.isReadable()) {
            String line = readLine(buf);
            if (line == null) {
                break;
            }
            if (line.isEmpty()) {
                break;
            }
        }
    }

    /**
     * 格式化IPv6地址
     */
    private String formatIPv6(byte[] ipBytes) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 16; i += 2) {
            if (i > 0) sb.append(":");
            sb.append(String.format("%02x%02x", ipBytes[i] & 0xFF, ipBytes[i + 1] & 0xFF));
        }
        return sb.toString();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        logger.info("本地连接断开: channelId={}", channelId);

        // 通知服务器断开连接
        ProxyMessage disconnectMsg = new ProxyMessage(ProxyMessage.TYPE_DISCONNECT);
        disconnectMsg.setChannelId(channelId);
        serverChannel.writeAndFlush(disconnectMsg);

        clientHandler.unregisterLocalChannel(channelId);

        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        logger.error("本地连接异常: channelId={}", channelId, cause);
        ctx.close();
    }
}
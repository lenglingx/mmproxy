package com.imddy.mmproxy.common;


import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToMessageCodec;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * 代理消息编解码器
 * 协议格式：
 * +------+----------+-------------+----------+----------+--------+------+
 * | 魔数 | 消息类型 | channelId长度| channelId| host长度 | host   | port |
 * | 2字节| 1字节    | 4字节        | 变长     | 4字节    | 变长   | 4字节|
 * +------+----------+-------------+----------+----------+--------+------+
 * | token长度 | token | 数据长度 | 数据    |
 * | 4字节     | 变长  | 4字节    | 变长    |
 * +-----------+-------+----------+---------+
 */
public class ProxyMessageCodec extends MessageToMessageCodec<ByteBuf, ProxyMessage> {

    private static final short MAGIC_NUMBER = (short) 0xABCD;

    @Override
    protected void encode(ChannelHandlerContext ctx, ProxyMessage msg, List<Object> out) throws Exception {
        ByteBuf buf = ctx.alloc().buffer();

        // 魔数
        buf.writeShort(MAGIC_NUMBER);

        // 消息类型
        buf.writeByte(msg.getType());

        // channelId
        writeString(buf, msg.getChannelId());

        // host
        writeString(buf, msg.getHost());

        // port
        buf.writeInt(msg.getPort());

        // token
        writeString(buf, msg.getToken());

        // data
        if (msg.getData() != null && msg.getData().length > 0) {
            buf.writeInt(msg.getData().length);
            buf.writeBytes(msg.getData());
        } else {
            buf.writeInt(0);
        }

        out.add(buf);
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf buf, List<Object> out) throws Exception {
        if (buf.readableBytes() < 7) { // 最小长度：魔数(2) + 类型(1) + channelId长度(4)
            return;
        }

        buf.markReaderIndex();

        // 验证魔数
        short magic = buf.readShort();
        if (magic != MAGIC_NUMBER) {
            buf.resetReaderIndex();
            throw new IllegalStateException("Invalid magic number: " + magic);
        }

        ProxyMessage msg = new ProxyMessage();

        // 消息类型
        msg.setType(buf.readByte());

        // channelId
        msg.setChannelId(readString(buf));

        // host
        msg.setHost(readString(buf));

        // port
        msg.setPort(buf.readInt());

        // token
        msg.setToken(readString(buf));

        // data
        int dataLength = buf.readInt();
        if (dataLength > 0) {
            byte[] data = new byte[dataLength];
            buf.readBytes(data);
            msg.setData(data);
        }

        out.add(msg);
    }

    private void writeString(ByteBuf buf, String str) {
        if (str == null || str.isEmpty()) {
            buf.writeInt(0);
        } else {
            byte[] bytes = str.getBytes(StandardCharsets.UTF_8);
            buf.writeInt(bytes.length);
            buf.writeBytes(bytes);
        }
    }

    private String readString(ByteBuf buf) {
        int length = buf.readInt();
        if (length <= 0) {
            return null;
        }
        byte[] bytes = new byte[length];
        buf.readBytes(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}

package com.imddy.mmproxy.common;

import java.io.Serializable;

/**
 * 代理消息协议
 */
public class ProxyMessage implements Serializable {
    private static final long serialVersionUID = 1L;

    // 消息类型
    public static final byte TYPE_HEARTBEAT = 0x01;      // 心跳
    public static final byte TYPE_AUTH = 0x02;           // 认证
    public static final byte TYPE_CONNECT = 0x03;        // 连接请求
    public static final byte TYPE_CONNECT_SUCCESS = 0x04;// 连接成功
    public static final byte TYPE_CONNECT_FAILURE = 0x05;// 连接失败
    public static final byte TYPE_DATA = 0x06;           // 数据传输
    public static final byte TYPE_DISCONNECT = 0x07;     // 断开连接

    private byte type;              // 消息类型
    private String channelId;       // 通道ID
    private String host;            // 目标主机
    private int port;               // 目标端口
    private byte[] data;            // 数据内容
    private String token;           // 认证token

    public ProxyMessage() {
    }

    public ProxyMessage(byte type) {
        this.type = type;
    }

    // Getters and Setters
    public byte getType() {
        return type;
    }

    public void setType(byte type) {
        this.type = type;
    }

    public String getChannelId() {
        return channelId;
    }

    public void setChannelId(String channelId) {
        this.channelId = channelId;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public byte[] getData() {
        return data;
    }

    public void setData(byte[] data) {
        this.data = data;
    }

    public String getToken() {
        return token;
    }

    public void setToken(String token) {
        this.token = token;
    }

    @Override
    public String toString() {
        return "ProxyMessage{" +
                "type=" + type +
                ", channelId='" + channelId + '\'' +
                ", host='" + host + '\'' +
                ", port=" + port +
                ", dataLength=" + (data != null ? data.length : 0) +
                '}';
    }
}
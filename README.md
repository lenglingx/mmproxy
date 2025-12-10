# mmproxy


### proxy 是一种代理服务，主要解决网络的问题。

典型的应用场景如下：

1. 我只可以访问本地，只能通过代理服务访问外网，这种情况之1就把client安装在本地，把server安装在代理服务器。
2. ...。

### 名词解释：


### 网络图

![FRP](./docs/网络图.png)

### 使用

#### 1. 环境要求：`JRE 21+`

#### 2. 服务端配置及启动

```shell script
java -jar mmproxy-server.jar 
java -jar mmproxy-server.jar 7777 admin123
```
#### 3 客户端配置及启动

```shell script
java -jar mmproxy-client.jar 
java -jar mmproxy-client.jar 192.168.202.1 7777 admin123 1080
```
#### 4 测试

```shell script
# 测试HTTP代理
curl -x http://127.0.0.1:1080 http://www.baidu.com

# 测试HTTPS代理
curl -x http://127.0.0.1:1080 https://www.baidu.com

# 测试SOCKS5代理
curl --socks5 127.0.0.1:1080 http://www.baidu.com

```

### For Developer
项目打包
```shell script
mvn clean package 
```


### 使用效果截图

![FRP](./docs/curl请求.png)

![FRP](./docs/运行效果.png)





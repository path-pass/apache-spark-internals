# NettyRpcEnv { #nettyrpcenv }

`NettyRpcEnv` 是一种使用 [Netty](https://netty.io/) 的 [RpcEnv](RpcEnv.md)。Netty 是 _"an asynchronous event-driven network application framework for rapid development of maintainable high performance protocol servers & clients"_（一个异步、事件驱动的网络应用框架，用于快速开发易于维护的高性能协议服务器和客户端）。

## 创建实例 { #creating-instance }

创建 `NettyRpcEnv` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="javaSerializerInstance"> [JavaSerializerInstance](../serializer/JavaSerializerInstance.md)
* <span id="host"> 主机名
* <span id="securityManager"> `SecurityManager`
* <span id="numUsableCores"> CPU 核数

以下情况会创建 `NettyRpcEnv`：

* 请求 `NettyRpcEnvFactory` [创建 RpcEnv](NettyRpcEnvFactory.md#create)时

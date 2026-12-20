# 基于 Netty 的 RpcEnv { #netty-based-rpcenv }

当 rpc:index.md#settings[spark.rpc] 为 `netty` 或 `org.apache.spark.rpc.netty.NettyRpcEnvFactory` 时，由 `NettyRpcEnvFactory` 创建基于 Netty 的 RPC 环境。

NettyRpcEnv 只在 spark-driver.md[driver] 上启动。参见 <<client-mode, 客户端模式>>。

默认监听端口为 `7077`。

NettyRpcEnv 启动时，会记录如下 INFO 日志：

```
Successfully started service 'NettyRpcEnv' on port 0.
```

== [[thread-pools]] 线程池

=== shuffle-server-ID

`EventLoopGroup` 使用名为 `shuffle-server-ID` 的守护线程池，其中 `ID` 是 Shuffle 服务器所用 `NioEventLoopGroup`（`NIO`）或 `EpollEventLoopGroup`（`EPOLL`）的唯一整数标识。

CAUTION: FIXME 审阅 Netty 的 `NioEventLoopGroup`。

CAUTION: FIXME `SO_BACKLOG`、`SO_RCVBUF`、`SO_SNDBUF` 这些通道选项在哪里使用？

=== dispatcher-event-loop-ID

NettyRpcEnv 的 Dispatcher 使用固定大小的守护线程池，线程数为 <<settings, spark.rpc.netty.dispatcher.numThreads>>。

线程名的格式为 `dispatcher-event-loop-ID`，其中 `ID` 是按顺序分配的唯一整数。

它会在所有线程上启动消息处理循环。

=== netty-rpc-env-timeout

NettyRpcEnv 使用由一个守护线程组成的定时任务线程池 `netty-rpc-env-timeout`。

```
"netty-rpc-env-timeout" #87 daemon prio=5 os_prio=31 tid=0x00007f887775a000 nid=0xc503 waiting on condition [0x0000000123397000]
```

=== netty-rpc-connection-ID

NettyRpcEnv 使用缓存型守护线程池，最多 <<settings, spark.rpc.connect.threads>> 个线程。

线程名的格式为 `netty-rpc-connection-ID`，其中 `ID` 是按顺序分配的唯一整数。

== [[settings]] 设置

基于 Netty 的实现使用以下属性：

* `spark.rpc.io.mode`（默认值：`NIO`）：底层 IO 使用 `NIO` 还是 `EPOLL`。`NIO` 始终可用，而 `EPOLL` 只在 Linux 上可用。`NIO` 使用 `io.netty.channel.nio.NioEventLoopGroup`，`EPOLL` 使用 `io.netty.channel.epoll.EpollEventLoopGroup`。
* `spark.shuffle.io.numConnectionsPerPeer` 始终等于 `1`
* `spark.rpc.io.threads`（默认值：`0`；最大值：`8`）：Netty 客户端和服务器线程池使用的线程数。
** `spark.shuffle.io.serverThreads`（默认值：`spark.rpc.io.threads` 的值）
** `spark.shuffle.io.clientThreads`（默认值：`spark.rpc.io.threads` 的值）
* `spark.rpc.netty.dispatcher.numThreads`（默认值：JVM 可用的处理器数）
* `spark.rpc.connect.threads`（默认值：`64`）：在集群模式下用于与远程 RPC 端点通信
* `spark.port.maxRetries`（默认值：`16`；设置了 `spark.testing` 时，测试用值为 `100`）：控制绑定端口时最多可以尝试或重试多少次，超过该次数就放弃。

== [[endpoints]] 端点

* `endpoint-verifier`（`RpcEndpointVerifier`）：一个 rpc:RpcEndpoint.md[RpcEndpoint]，供远程 RpcEnv 查询某个 RpcEndpoint 是否存在。它使用跟踪已注册端点的 `Dispatcher`，并对 `CheckExistence` 消息回复 `true`/`false`。

在把端点的引用返回给客户端之前，会用 `endpoint-verifier` 检查给定端点是否存在。

一个用例是 spark-standalone.md#AppClient[AppClient 连接到 standalone Master]，然后再注册它所代表的应用程序。

CAUTION: FIXME 谁会使用 `endpoint-verifier`，又会如何使用？

== 消息分发器

消息分发器负责把 RPC 消息路由到相应的端点。

它使用固定大小的守护线程池 `dispatcher-event-loop` 分发消息，线程数为 `spark.rpc.netty.dispatcher.numThreads`。

```
"dispatcher-event-loop-0" #26 daemon prio=5 os_prio=31 tid=0x00007f8877153800 nid=0x7103 waiting on condition [0x000000011f78b000]
```

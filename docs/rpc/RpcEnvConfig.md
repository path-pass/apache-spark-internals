= RpcEnvConfig
:page-toclevels: -1

[[creating-instance]]
*RpcEnvConfig* 是 rpc:RpcEnv.md[] 的配置，包含：

* [[conf]] SparkConf.md[]
* [[name]] 系统名称
* [[bindAddress]] 绑定地址
* [[advertiseAddress]] 对外通告地址
* [[port]] 端口
* [[securityManager]] SecurityManager
* [[numUsableCores]] CPU 核数
* <<clientMode, clientMode 标志>>

使用 RpcEnv 工具 rpc:RpcEnv.md#create[创建 RpcEnv]（通过 rpc:RpcEnvFactory.md[]）时，会创建 RpcEnvConfig。

== [[clientMode]] 客户端模式

在 core:SparkEnv.md#createDriverEnv[初始化 driver] 或 core:SparkEnv.md#createExecutorEnv[executor] 的过程中使用 `RpcEnv.create` 初始化 RPC 环境时，driver 的 `clientMode` 为 `false`，executor 的为 `true`。

以下内容几乎逐字摘自 [SPARK-10997 Netty-based RPC env should support a "client-only" mode](https://issues.apache.org/jira/browse/SPARK-10997) 及其 [提交](https://github.com/apache/spark/commit/71d1c907dec446db566b19f912159fd8f46deb7d)：

"Client mode" means the RPC env will not listen for incoming connections.

（“客户端模式”指 RPC 环境不监听传入的连接。）

This allows certain processes in the Spark stack (such as Executors or tha YARN client-mode AM) to act as pure clients when using the netty-based RPC backend, reducing the number of sockets Spark apps need to use and also the number of open ports.

（这样，在使用基于 Netty 的 RPC 后端时，Spark 技术栈中的某些进程，例如 executor 或 YARN client 模式下的 AM，就可以充当纯客户端，从而减少 Spark 应用程序需要使用的套接字数量以及打开的端口数量。）

The AM connects to the driver in "client mode", and that connection is used for all driver -- AM communication, and so the AM is properly notified when the connection goes down.

（AM 以“客户端模式”连接到 driver，driver 与 AM 之间的所有通信都使用这条连接，因此连接断开时 AM 能够正确收到通知。）

因此，在“一般”情况下（即非 YARN 场景），executor 启用 `clientMode` 标志，driver 则禁用。

不过，在 Spark on YARN 的 `client` 部署模式下，spark-yarn-applicationmaster.md#runExecutorLauncher-sparkYarnAM[ApplicationMaster] 创建 RPC 环境 `sparkYarnAM` 时，会显式启用 `clientMode` 标志。

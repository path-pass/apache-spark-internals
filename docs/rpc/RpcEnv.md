# RpcEnv { #rpcenv }

`RpcEnv` 是 [RPC 环境](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### <span id="address"> address { #address }

```scala
address: RpcAddress
```

该 RPC 环境的 [RpcAddress](RpcAddress.md)

### <span id="asyncSetupEndpointRefByURI"> asyncSetupEndpointRefByURI { #asyncsetupendpointrefbyuri }

```scala
asyncSetupEndpointRefByURI(
  uri: String): Future[RpcEndpointRef]
```

按 URI 异步查找 RPC 端点的 [RpcEndpointRef](RpcEndpointRef.md)

以下情况会使用：

* 创建 `WorkerWatcher` 时
* 调用 `CoarseGrainedExecutorBackend` 的 [onStart](../executor/CoarseGrainedExecutorBackend.md#onStart) 时
* 调用 `RpcEnv` 的 [setupEndpointRefByURI](#setupEndpointRefByURI) 时

### <span id="awaitTermination"> awaitTermination { #awaittermination }

```scala
awaitTermination(): Unit
```

阻塞当前线程，直到 RPC 环境终止

以下情况会使用：

* 调用 `SparkEnv` 的 [stop](../SparkEnv.md#stop) 时
* 调用 `ClientApp`（Spark Standalone）的 `start` 时
* 调用 `LocalSparkCluster`（Spark Standalone）的 `stop` 时
* 启动 `Master`（Spark Standalone）和 `Worker`（Spark Standalone）时
* 调用 `CoarseGrainedExecutorBackend` 的 [run](../executor/CoarseGrainedExecutorBackend.md#run) 时

### <span id="deserialize"> deserialize { #deserialize }

```scala
deserialize[T](
  deserializationAction: () => T): T
```

以下情况会使用：

* 调用 `PersistenceEngine` 的 `readPersistedData` 时
* 调用 `NettyRpcEnv` 的 [deserialize](NettyRpcEnv.md#deserialize) 时

### <span id="endpointRef"> endpointRef { #endpointref }

```scala
endpointRef(
  endpoint: RpcEndpoint): RpcEndpointRef
```

以下情况会使用：

* 从 `RpcEndpoint` 获取[指向自身的 RpcEndpointRef](RpcEndpoint.md#self) 时

### <span id="fileServer"> RpcEnvFileServer { #rpcenvfileserver }

```scala
fileServer: RpcEnvFileServer
```

该 RPC 环境的 [RpcEnvFileServer](RpcEnvFileServer.md)

以下情况会使用：

* 调用 `SparkContext` 的 [addFile](../SparkContext.md#addFile) 和 [addJar](../SparkContext.md#addJar) 时，以及[创建](../SparkContext-creating-instance-internals.md#spark.repl.class.outputDir) `SparkContext` 并注册 REPL 输出目录时

### <span id="openChannel"> openChannel { #openchannel }

```scala
openChannel(
  uri: String): ReadableByteChannel
```

打开一个通道，用于下载给定 URI 处的文件

以下情况会使用：

* 使用 `Utils` 工具执行 [doFetchFile](../Utils.md#doFetchFile) 时
* 调用 `ExecutorClassLoader` 的 `getClassFileInputStreamFromSparkRPC` 时

### <span id="setupEndpoint"> setupEndpoint { #setupendpoint }

```scala
setupEndpoint(
  name: String,
  endpoint: RpcEndpoint): RpcEndpointRef
```

### <span id="shutdown"> shutdown { #shutdown }

```scala
shutdown(): Unit
```

异步关闭该 RPC 环境。要确保该 `RpcEnv` 成功退出，请使用 [awaitTermination](#awaitTermination)

以下情况会使用：

* 调用 `SparkEnv` 的 [stop](../SparkEnv.md#stop) 时
* 调用 `LocalSparkCluster`（Spark Standalone）的 `stop` 时
* 启动 `DriverWrapper` 时
* [启动](../executor/CoarseGrainedExecutorBackend.md#run) `CoarseGrainedExecutorBackend` 时
* 在服务器模式下请求 `NettyRpcEnvFactory` [创建 RpcEnv](NettyRpcEnvFactory.md#create)，但未能分配端口时

### <span id="stop"> 停止 RpcEndpointRef { #stopping-rpcendpointref }

```scala
stop(
  endpoint: RpcEndpointRef): Unit
```

以下情况会使用：

* 调用 `SparkContext` 的 [stop](../SparkContext.md#stop) 时
* 调用 `RpcEndpoint` 的 [stop](RpcEndpoint.md#stop) 时
* 调用 `BlockManager` 的 [stop](../storage/BlockManager.md#stop) 时
* _在 Spark SQL 中_

## 实现 { #implementations }

* [NettyRpcEnv](NettyRpcEnv.md)

## 创建实例 { #creating-instance }

创建 `RpcEnv` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)

`RpcEnv` 通过工具方法 [RpcEnv.create](#create) 创建。

??? note "抽象类"
    `RpcEnv` 是抽象类，不能直接创建。创建 RpcEnv 的[具体实现](#implementations)时，会间接创建它。

## <span id="create"> 创建 RpcEnv { #creating-rpcenv }

```scala
create(
  name: String,
  host: String,
  port: Int,
  conf: SparkConf,
  securityManager: SecurityManager,
  clientMode: Boolean = false): RpcEnv // (1)
create(
  name: String,
  bindAddress: String,
  advertiseAddress: String,
  port: Int,
  conf: SparkConf,
  securityManager: SecurityManager,
  numUsableCores: Int,
  clientMode: Boolean): RpcEnv
```

1. `numUsableCores` 使用 `0`

`create` 创建一个 [NettyRpcEnvFactory](NettyRpcEnvFactory.md)，然后将所有给定参数封装到一个新的 [RpcEnvConfig](RpcEnvConfig.md) 中，并请求该工厂使用此配置[创建 RpcEnv](NettyRpcEnvFactory.md#create)。

以下情况会使用 `create`：

* 请求 `SparkEnv` 工具[创建 SparkEnv](../SparkEnv.md#create) 时；对 executor 开启 `clientMode` 标志，对 driver 则关闭
* `clientMode` 标志为 `true` 时：

    * 调用 `CoarseGrainedExecutorBackend` 的 [run](../executor/CoarseGrainedExecutorBackend.md#run) 时
    * 调用 `ClientApp`（Spark Standalone）的 `start` 时
    * 调用 `Master`（Spark Standalone）的 `startRpcEnvAndEndpoint` 时
    * 调用 `Worker`（Spark Standalone）的 `startRpcEnvAndEndpoint` 时
    * 启动 `DriverWrapper` 时
    * 在 client 部署模式下调用 `ApplicationMaster`（Spark on YARN）的 `runExecutorLauncher` 时

## <span id="defaultLookupTimeout"> 默认端点查找超时 { #default-endpoint-lookup-timeout }

`RpcEnv` 使用默认查找超时来……FIXME

解析远程端点时，本地 RPC 环境会连接到远程 RPC 环境，这称为 **端点查找**。可以通过以下配置项设置端点查找的超时时间。

下面是按优先级排列的 **查找超时** 属性列表，越靠前优先级越高：

* [spark.rpc.lookupTimeout](../configuration-properties.md#spark.rpc.lookupTimeout)
* [spark.network.timeout](#spark.network.timeout)

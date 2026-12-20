---
tags:
  - DeveloperApi
---

# SparkEnv

`SparkEnv` 是 **Spark 执行环境（Spark Execution Environment）** 的句柄，其中包含 Apache Spark 的各项[核心服务](#services)（这些服务相互协作，为 Spark 应用程序搭建起分布式计算平台）。

[driver](#createDriverEnv) 和 [executor](#createExecutorEnv) 各有一个独立的 `SparkEnv`。

## <span id="services"> 核心服务 { #core-services }

属性 | 服务
---------|----------
 <span id="blockManager"> blockManager | [BlockManager](storage/BlockManager.md)
 <span id="broadcastManager"> broadcastManager | [BroadcastManager](broadcast-variables/BroadcastManager.md)
 <span id="closureSerializer"> closureSerializer | [Serializer](serializer/Serializer.md)
 <span id="conf"> conf | [SparkConf](SparkConf.md)
 <span id="mapOutputTracker"> mapOutputTracker | [MapOutputTracker](scheduler/MapOutputTracker.md)
 <span id="memoryManager"> memoryManager | [MemoryManager](memory/MemoryManager.md)
 <span id="metricsSystem"> metricsSystem | [MetricsSystem](metrics/MetricsSystem.md)
 <span id="outputCommitCoordinator"> outputCommitCoordinator | [OutputCommitCoordinator](OutputCommitCoordinator.md)
 <span id="rpcEnv"> rpcEnv | [RpcEnv](rpc/RpcEnv.md)
 <span id="securityManager"> securityManager | SecurityManager
 <span id="serializer"> serializer | [Serializer](serializer/Serializer.md)
 <span id="serializerManager"> serializerManager | [SerializerManager](serializer/SerializerManager.md)
 <span id="shuffleManager"> shuffleManager | [ShuffleManager](shuffle/ShuffleManager.md)

## 创建实例 { #creating-instance }

创建 `SparkEnv` 需要以下参数：

* <span id="executorId"> Executor ID
* [RpcEnv](#rpcEnv)
* [Serializer](#serializer)
* [Serializer](#closureSerializer)
* [SerializerManager](#serializerManager)
* [MapOutputTracker](#mapOutputTracker)
* [ShuffleManager](#shuffleManager)
* [BroadcastManager](#broadcastManager)
* [BlockManager](#blockManager)
* [SecurityManager](#securityManager)
* [MetricsSystem](#metricsSystem)
* [MemoryManager](#memoryManager)
* [OutputCommitCoordinator](#outputCommitCoordinator)
* [SparkConf](#conf)

`SparkEnv` 通过 [create](#create) 工具方法创建。

## <span id="driverTmpDir"> Driver 的临时目录 { #drivers-temporary-directory }

```scala
driverTmpDir: Option[String]
```

`SparkEnv` 定义了内部字段 `driverTmpDir`，供 driver 用作通过 [SparkContext.addFile](SparkContext.md#addFile) 添加的文件的[根目录](SparkFiles.md#getRootDirectory)。

`driverTmpDir` 初始时未定义，只有在使用 `SparkEnv` 工具[创建"基础" SparkEnv](#create) 时，才会为 driver 定义它。

### <span id="driverTmpDir-demo"> 演示 { #demo }

```text
import org.apache.spark.SparkEnv
```

```scala
// :pa -raw
// BEGIN
package org.apache.spark
object BypassPrivateSpark {
  def driverTmpDir(sparkEnv: SparkEnv) = {
    sparkEnv.driverTmpDir
  }
}
// END
```

```scala
val driverTmpDir = org.apache.spark.BypassPrivateSpark.driverTmpDir(SparkEnv.get).get
```

上面的代码等价于下面这段：

```scala
import org.apache.spark.SparkFiles
SparkFiles.getRootDirectory
```

## <span id="createDriverEnv"> 为 Driver 创建 SparkEnv { #creating-sparkenv-for-driver }

```scala
createDriverEnv(
  conf: SparkConf,
  isLocal: Boolean,
  listenerBus: LiveListenerBus,
  numCores: Int,
  mockOutputCommitCoordinator: Option[OutputCommitCoordinator] = None): SparkEnv
```

`createDriverEnv` 为 driver 创建一个 SparkEnv 执行环境。

![driver 的 Spark 环境](images/sparkenv-driver.png)

`createDriverEnv` 接收一个 [SparkConf](SparkConf.md) 实例、是否以本地模式运行、scheduler:LiveListenerBus.md[]、本地模式下用于执行的核数（否则为 `0`），以及一个 [OutputCommitCoordinator](OutputCommitCoordinator.md)（默认：无）。

`createDriverEnv` 会确保 spark-driver.md#spark_driver_host[spark.driver.host] 和 spark-driver.md#spark_driver_port[spark.driver.port] 这两项设置已定义。

然后它把调用直接转交给 <<create, create 辅助方法>>（传入 executor id `driver`、启用 `isDriver`，以及各输入参数）。

[创建](SparkContext.md#createSparkEnv) `SparkContext` 时会调用 `createDriverEnv`。

## <span id="createExecutorEnv"> 为 Executor 创建 SparkEnv { #creating-sparkenv-for-executor }

```scala
createExecutorEnv(
  conf: SparkConf,
  executorId: String,
  hostname: String,
  numCores: Int,
  ioEncryptionKey: Option[Array[Byte]],
  isLocal: Boolean): SparkEnv
createExecutorEnv(
  conf: SparkConf,
  executorId: String,
  bindAddress: String,
  hostname: String,
  numCores: Int,
  ioEncryptionKey: Option[Array[Byte]],
  isLocal: Boolean): SparkEnv
```

`createExecutorEnv` 创建 **executor 的（执行）环境**，即 executor 的 Spark 执行环境。

![executor 的 Spark 环境](images/sparkenv-executor.png)

`createExecutorEnv` 只是 <<create, 创建基础 SparkEnv>>（传入所有输入参数），并 <<set, 将其设为当前 SparkEnv>>。

NOTE: 核数 `numCores` 通过 `CoarseGrainedExecutorBackend` 的 `--cores` 命令行选项配置，具体取决于集群管理器。

`CoarseGrainedExecutorBackend` 工具执行 `run` 时会调用 `createExecutorEnv`。

## <span id="create"> 创建"基础" SparkEnv { #creating-base-sparkenv }

```scala
create(
  conf: SparkConf,
  executorId: String,
  bindAddress: String,
  advertiseAddress: String,
  port: Option[Int],
  isLocal: Boolean,
  numUsableCores: Int,
  ioEncryptionKey: Option[Array[Byte]],
  listenerBus: LiveListenerBus = null,
  mockOutputCommitCoordinator: Option[OutputCommitCoordinator] = None): SparkEnv
```

`create` 创建"基础" `SparkEnv`（driver 和 executor 共用的部分）。

`create` [创建一个 RpcEnv](rpc/RpcEnv.md#create)：在 driver 上名为 **sparkDriver**，在 executor 上名为 **sparkExecutor**。

`create` 创建一个 [Serializer](serializer/Serializer.md)（依据 [spark.serializer](configuration-properties.md#spark.serializer) 配置属性）。`create` 会向日志打印如下 DEBUG 消息：

```text
Using serializer: [serializer]
```

`create` 创建一个 [SerializerManager](serializer/SerializerManager.md)。

`create` 创建一个 `JavaSerializer` 作为闭包序列化器。

`creates` 创建一个 [BroadcastManager](broadcast-variables/BroadcastManager.md)。

`creates` 创建一个 [MapOutputTrackerMaster](scheduler/MapOutputTrackerMaster.md)（在 driver 上）或 [MapOutputTrackerWorker](scheduler/MapOutputTrackerWorker.md)（在 executor 上）。`creates` 以 **MapOutputTracker** 为名注册或查找一个 [MapOutputTrackerMasterEndpoint](scheduler/MapOutputTrackerMasterEndpoint.md)。`creates` 会向日志打印如下 INFO 消息（仅在 driver 上）：

```text
Registering MapOutputTracker
```

`creates` 创建一个 [ShuffleManager](shuffle/ShuffleManager.md)（依据 [spark.shuffle.manager](configuration-properties.md#spark.shuffle.manager) 配置属性）。

`create` 创建一个 [UnifiedMemoryManager](memory/UnifiedMemoryManager.md)。

启用 [spark.shuffle.service.enabled](external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 配置属性时，`create` 会创建一个 [ExternalBlockStoreClient](storage/ExternalBlockStoreClient.md)。

`create` 创建一个 [BlockManagerMaster](storage/BlockManagerMaster.md)。

`create` 创建一个 [NettyBlockTransferService](storage/NettyBlockTransferService.md)。

![为 Driver 创建 BlockManager](images/core/sparkenv-driver-blockmanager.png)

![为 Executor 创建 BlockManager](images/core/sparkenv-executor-blockmanager.png)

`create` 创建一个 [BlockManager](storage/BlockManager.md)。

`create` 创建一个 [MetricsSystem](metrics/MetricsSystem.md#createMetricsSystem)。

`create` 创建一个 [OutputCommitCoordinator](OutputCommitCoordinator.md)，并以 **OutputCommitCoordinator** 为名注册或查找一个 `OutputCommitCoordinatorEndpoint`。

`create` 创建一个 [SparkEnv](#creating-instance)（把所有服务"缝合"在一起）。

## 日志 { #logging }

为 `org.apache.spark.SparkEnv` logger 启用 `ALL` 日志级别，即可查看其内部发生了什么。

在 `conf/log4j.properties` 中添加如下一行：

```text
log4j.logger.org.apache.spark.SparkEnv=ALL
```

参见 [日志](spark-logging.md)。

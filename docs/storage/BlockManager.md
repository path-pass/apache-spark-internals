# BlockManager { #blockmanager }

`BlockManager` 管理数据块（_数据片段_）的存储，这些数据块可以存放在[内存](#memoryStore)和[磁盘](#diskStore)中。

![BlockManager 与存储](../images/storage/BlockManager.png)

`BlockManager` 作为 [driver](../driver.md) 和 [executor](../executor/Executor.md) 进程的一部分运行。

`BlockManager` 提供接口，借助各种[存储](#stores)（即内存、磁盘和堆外内存），在本地和远程上传和拉取数据块。

**缓存数据块** 是内存大小与磁盘大小之和不为零的数据块。

!!! tip
    使用 [Web UI](../webui/index.md)（尤其是 [Storage](../webui/StorageTab.md) 和 [Executors](../webui/ExecutorsTab.md) 标签页）监控已用内存。

!!! tip
    使用 [spark-submit](../tools/spark-submit/index.md) 的命令行选项（即用于 driver 的 [--driver-memory](../tools/spark-submit/index.md#driver-memory) 和用于 executor 的 [--executor-memory](../tools/spark-submit/index.md#executor-memory)），或与之等价的 Spark 属性（即 [spark.executor.memory](../tools/spark-submit/index.md#spark.executor.memory) 和 [spark.driver.memory](../tools/spark-submit/index.md#spark_driver_memory)）控制存储内存的大小。

[启用外部 Shuffle 服务](#externalShuffleServiceEnabled) 时，BlockManager 使用 [ExternalShuffleClient](#externalBlockStoreClient) 读取（其他 executor 的）shuffle 文件。

## 创建实例 { #creating-instance }

创建 `BlockManager` 需要以下参数：

* [Executor ID](#executorId)
* [RpcEnv](#rpcEnv)
* [BlockManagerMaster](#master)
* <span id="serializerManager"> [SerializerManager](../serializer/SerializerManager.md)
* <span id="conf"> [SparkConf](../SparkConf.md)
* [MemoryManager](#memoryManager)
* [MapOutputTracker](#mapOutputTracker)
* [ShuffleManager](#shuffleManager)
* [BlockTransferService](#blockTransferService)
* <span id="securityManager"> `SecurityManager`
* <span id="externalBlockStoreClient"> 可选的 [ExternalBlockStoreClient](ExternalBlockStoreClient.md)

创建时，`BlockManager` 根据配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 设置内部标志 [externalShuffleServiceEnabled](#externalShuffleServiceEnabled)。

然后，`BlockManager` 创建一个 [DiskBlockManager](DiskBlockManager.md) 实例；未使用外部 shuffle 服务时，会要求启用 `deleteFilesOnStop` 标志。

`BlockManager` 创建名为 **block-manager-future** 的守护缓存线程池，最多 128 个线程，即 `futureExecutionContext`。

`BlockManager` 从给定的 `MemoryManager` 获取最大[堆内](../memory/MemoryManager.md#maxOnHeapStorageMemory)和[堆外](../memory/MemoryManager.md#maxOffHeapStorageMemory)存储内存，据此计算可使用的最大内存，即 `maxMemory`。

`BlockManager` 计算外部 shuffle 服务使用的端口，即 `externalShuffleServicePort`。

`BlockManager` 创建一个读取其他 executor 的 shuffle 文件的客户端，即 `shuffleClient`。如果使用外部 shuffle 服务……FIXME

`BlockManager` 设置该 BlockManager 从 driver 刷新数据块位置之前允许的[最大失败次数](../configuration-properties.md#spark.block.failures.beforeLocationRefresh)，即 `maxFailuresBeforeLocationRefresh`。

`BlockManager` 用输入的 [RpcEnv](../rpc/RpcEnv.md)、自身和 [MapOutputTracker](../scheduler/MapOutputTracker.md) 注册一个 [BlockManagerSlaveEndpoint](BlockManagerSlaveEndpoint.md)，即 `slaveEndpoint`。

Spark 应用程序启动时，为 driver 和 executor [创建](../SparkEnv.md#create-BlockManager) `SparkEnv` 时，会创建 `BlockManager`。

![BlockManager 与 SparkEnv](../images/storage/BlockManager-SparkEnv.png)

## <span id="memoryManager"> MemoryManager { #memorymanager }

[创建](#creating-instance) `BlockManager` 时会传入一个 [MemoryManager](../memory/MemoryManager.md)。

`BlockManager` 在以下场景使用该 `MemoryManager`：

* 创建 [MemoryStore](#memoryStore)，随后再把它设置给 [MemoryManager](../memory/MemoryManager.md#setMemoryStore)，形成“循环依赖”

* 初始化 [maxOnHeapMemory](#maxOnHeapMemory) 和 [maxOffHeapMemory](#maxOffHeapMemory)，用于上报

## <span id="diskBlockManager"> DiskBlockManager { #diskblockmanager }

[创建](#creating-instance) `BlockManager` 时，它会创建一个 [DiskBlockManager](DiskBlockManager.md)。

![DiskBlockManager 与 BlockManager](../images/storage/DiskBlockManager-BlockManager.png)

`BlockManager` 在以下场景使用 `BlockManager`（原文如此，应指 DiskBlockManager）：

* 创建 [DiskStore](#diskStore)
* 在启用了 [externalShuffleServiceEnabled](#externalShuffleServiceEnabled) 的 executor 上[初始化](#initialize)时，[向本地外部 shuffle 服务注册 executor](#registerWithExternalShuffleServer)

其他 Spark 系统可以通过引用 `diskBlockManager` 获取该 `DiskBlockManager`。

```scala
import org.apache.spark.SparkEnv
SparkEnv.get.blockManager.diskBlockManager
```

## <span id="migratableResolver"> MigratableResolver { #migratableresolver }

```scala
migratableResolver: MigratableResolver
```

`BlockManager` 从 [ShuffleManager](#shuffleManager) 获取 [ShuffleBlockResolver](../shuffle/ShuffleManager.md#shuffleBlockResolver)（假定它是一个 `MigratableResolver`），从而创建对 [MigratableResolver](../shuffle/MigratableResolver.md) 的引用。

??? note "惰性值"
    `migratableResolver` 是一个 Scala **惰性值**（lazy value），保证初始化代码只执行一次（在第一次访问时），此后计算出的值不再改变。

!!! note "private[storage]"
    `migratableResolver` 是 `private[storage]`，因此 `org.apache.spark.storage` 包中的其他类可以访问它。

以下情况会使用 `migratableResolver`：

* 调用 `BlockManager` 的 [putBlockDataAsStream](#putBlockDataAsStream) 时
* 调用 `ShuffleMigrationRunnable` 的 [run](ShuffleMigrationRunnable.md#run) 时
* 调用 `BlockManagerDecommissioner` 的 [refreshOffloadingShuffleBlocks](BlockManagerDecommissioner.md#refreshOffloadingShuffleBlocks) 时
* 调用 `FallbackStorage` 的 [copy](FallbackStorage.md#copy) 时

## <span id="getLocalDiskDirs"> 数据块存储的本地目录 { #local-directories-for-block-storage }

```scala
getLocalDiskDirs: Array[String]
```

`getLocalDiskDirs` 从 [DiskBlockManager](#diskBlockManager) 获取[数据块存储的本地目录](DiskBlockManager.md#localDirs)。

`getLocalDiskDirs` 是 [BlockDataManager](BlockDataManager.md#getLocalDiskDirs) 抽象的一部分。

`BlockManager` 在执行以下操作时也会使用 `getLocalDiskDirs`：

* [向本地外部 shuffle 服务注册](#registerWithExternalShuffleServer)
* [初始化](#initialize)
* [重新注册](#reregister)

## <span id="initialize"> 初始化 BlockManager { #initializing-blockmanager }

```scala
initialize(
  appId: String): Unit
```

`initialize` 请求 [BlockTransferService](#blockTransferService) [初始化](BlockTransferService.md#init)。

如果给定了 [ExternalBlockStoreClient](#externalBlockStoreClient)，`initialize` 会请求它[初始化](ExternalBlockStoreClient.md#init)。

`initialize` 根据配置属性 [spark.storage.replication.policy](../configuration-properties.md#spark.storage.replication.policy) 确定 [BlockReplicationPolicy](#blockReplicationPolicy)，并记录如下 INFO 日志：

```text
Using [priorityClass] for block replication policy
```

`initialize` 创建一个 [BlockManagerId](BlockManagerId.md)，并以该 `BlockManagerId`、[DiskBlockManager](#diskBlockManager) 的[本地目录](DiskBlockManager.md#localDirs)、[maxOnHeapMemory](#maxOnHeapMemory)、[maxOffHeapMemory](#maxOffHeapMemory) 和 [slaveEndpoint](#slaveEndpoint) 为参数，调用 [BlockManagerMaster](#master) 的 [registerBlockManager](BlockManagerMaster.md#registerBlockManager)。

`initialize` 把内部的 [BlockManagerId](#blockManagerId) 设为 [BlockManagerMaster](#master) 的响应（如果有），否则设为刚创建的 `BlockManagerId`。

[启用](#externalShuffleServiceEnabled)时，`initialize` 会初始化 [外部 Shuffle 服务器的地址](#shuffleServerId)，并记录如下 INFO 日志，其中包含 [externalShuffleServicePort](#externalShuffleServicePort)：

```text
external shuffle service port = [externalShuffleServicePort]
```

仅当在 executor 上运行且[启用了外部 Shuffle 服务](#externalShuffleServiceEnabled)时，`initialize` 会[向外部 Shuffle 服务器注册](#registerWithExternalShuffleServer)。

`initialize` 确定 [hostLocalDirManager](#hostLocalDirManager)。如果启用了配置属性 [spark.shuffle.readHostLocalDisk](../configuration-properties.md#spark.shuffle.readHostLocalDisk) 且禁用了 [spark.shuffle.useOldFetchProtocol](../configuration-properties.md#spark.shuffle.useOldFetchProtocol)，`initialize` 会使用 [ExternalBlockStoreClient](#externalBlockStoreClient)，按配置属性 [spark.storage.localDiskByExecutors.cacheSize](../configuration-properties.md#spark.storage.localDiskByExecutors.cacheSize) 创建 `HostLocalDirManager`。

最后，`initialize` 会记录如下 INFO 日志，其中包含 [blockManagerId](#blockManagerId)：

```text
Initialized BlockManager: [blockManagerId]
```

以下情况会使用 `initialize`：

* 在 driver 上[创建](../SparkContext-creating-instance-internals.md#BlockManager-initialization) `SparkContext` 时
* 在禁用 `isLocal` 标志的情况下[创建](../executor/Executor.md) `Executor` 时

### <span id="registerWithExternalShuffleServer"> 向外部 Shuffle 服务器注册 executor 的 BlockManager { #registering-executors-blockmanager-with-external-shuffle-server }

```scala
registerWithExternalShuffleServer(): Unit
```

`registerWithExternalShuffleServer` 向 [外部 Shuffle 服务](../external-shuffle-service/index.md) 注册（executor 的）`BlockManager`。

`registerWithExternalShuffleServer` 会记录如下 INFO 日志：

```text
Registering executor with local external shuffle service.
```

`registerWithExternalShuffleServer` 用 [DiskBlockManager](#diskBlockManager) 的 [localDirs](DiskBlockManager.md#localDirs) 和 [subDirsPerLocalDir](DiskBlockManager.md#subDirsPerLocalDir)，以及 [ShuffleManager](#shuffleManager) 的类名，创建一个 [ExecutorShuffleInfo](../external-shuffle-service/ExecutorShuffleInfo.md)。

`registerWithExternalShuffleServer` 以 [BlockManagerId](#shuffleServerId) 和该 `ExecutorShuffleInfo` 为参数，调用 [ExternalBlockStoreClient](#blockStoreClient) 的 [registerWithShuffleServer](ExternalBlockStoreClient.md#registerWithShuffleServer)，其间使用配置属性 [spark.shuffle.registration.maxAttempts](../configuration-properties.md#spark.shuffle.registration.maxAttempts) 和 `5` 秒的休眠时间。

如果在未达到最大尝试次数时发生任何异常，`registerWithExternalShuffleServer` 会记录如下 ERROR 日志，并休眠 5 秒：

```text
Failed to connect to external shuffle server, will retry [attempts] more times after waiting 5 seconds...
```

## <span id="blockManagerId"> BlockManagerId { #blockmanagerid }

`BlockManager` 使用 [BlockManagerId](BlockManagerId.md) 来……FIXME

## <span id="hostLocalDirManager"> HostLocalDirManager { #hostlocaldirmanager }

`BlockManager` 可以使用一个 `HostLocalDirManager`。

默认值：（未定义）

## <span id="blockReplicationPolicy"> BlockReplicationPolicy { #blockreplicationpolicy }

`BlockManager` 使用 [BlockReplicationPolicy](BlockReplicationPolicy.md) 来……FIXME

## <span id="externalShuffleServicePort"> 外部 Shuffle 服务的端口 { #external-shuffle-services-port }

[创建](#creating-instance)时，`BlockManager` 会确定 [外部 shuffle 服务的端口](StorageUtils.md#externalShuffleServicePort)。

该端口用于创建 [shuffleServerId](#shuffleServerId) 和 [HostLocalDirManager](#hostLocalDirManager)。

[preferExecutors](#preferExecutors) 也会使用该端口。

## <span id="subDirsPerLocalDir"> 配置属性 spark.diskStore.subDirectories { #sparkdiskstoresubdirectories-configuration-property }

`BlockManager` 使用配置属性 [spark.diskStore.subDirectories](../configuration-properties.md#spark.diskStore.subDirectories) 初始化局部值 `subDirsPerLocalDir`。

以下情况会使用 `subDirsPerLocalDir`：

* 调用 `IndexShuffleBlockResolver` 的 [getDataFile](../shuffle/IndexShuffleBlockResolver.md#getDataFile) 和 [getIndexFile](../shuffle/IndexShuffleBlockResolver.md#getIndexFile) 时
* 调用 `BlockManager` 的 [readDiskBlockFromSameHostExecutor](#readDiskBlockFromSameHostExecutor) 时

## <span id="getOrElseUpdate"> 拉取数据块，或计算（并存储）数据块 { #fetching-block-or-computing-and-storing-it }

```scala
getOrElseUpdate[T](
  blockId: BlockId,
  level: StorageLevel,
  classTag: ClassTag[T],
  makeIterator: () => Iterator[T]): Either[BlockResult, Iterator[T]]
```

!!! note "Map.getOrElseUpdate"
    _我认为_，可以说 `getOrElseUpdate` 类似于 Scala 中 [scala.collection.mutable.Map]({{ scala.api }}/scala/collection/mutable/Map.html) 的 [getOrElseUpdate]({{ scala.api }}/scala/collection/mutable/Map.html#getOrElseUpdate(key:K,op:=%3EV):V)。

    ```scala
    getOrElseUpdate(key: K, op: ⇒ V): V
    ```

    引用官方 scaladoc：

    > If given key `K` is already in this map, `getOrElseUpdate` returns the associated value `V`.
    >
    > （如果给定的键 `K` 已在该映射中，`getOrElseUpdate` 返回关联的值 `V`。）

    > Otherwise, `getOrElseUpdate` computes a value `V` from given expression `op`, stores with the key `K` in the map and returns that value.
    >
    > （否则，`getOrElseUpdate` 根据给定的表达式 `op` 计算值 `V`，以键 `K` 存入该映射，并返回该值。）

    由于 `BlockManager` 是以数据块 ID 标识数据块的键值存储，这个类比看起来非常贴切。

`getOrElseUpdate` 首先尝试按 `BlockId` [获取数据块](#get)：先从本地 BlockManager 获取，如果没有，再向远程对等节点请求。

如果找到该数据块，`getOrElseUpdate` 返回它的 `BlockResult`。

但如果（在 Spark 集群的所有 BlockManager 中都）没有找到该数据块，`getOrElseUpdate` 会以输入的 `BlockId`、`makeIterator` 函数和 `StorageLevel` 为参数，执行 [doPutIterator](#doPutIterator)。

`getOrElseUpdate` 根据结果分别处理：

* 对于 `None`，`getOrElseUpdate` 针对该 `BlockId` 执行 [getLocalValues](#getLocalValues)，最终返回 `BlockResult`，除非因内部错误抛出 `SparkException` 而终止
* 对于 `Some(iter)`，`getOrElseUpdate` 返回由 `T` 值组成的迭代器

以下情况会使用 `getOrElseUpdate`：

* 请求 `RDD` [获取或计算 RDD 分区](../rdd/RDD.md#getOrCompute)时，使用由 RDD 的 [id](../rdd/RDD.md#id) 和分区索引组成的 `RDDBlockId`。

### <span id="get"> 拉取数据块 { #fetching-block }

```scala
get[T: ClassTag](
  blockId: BlockId): Option[BlockResult]
```

`get` 先尝试从本地 BlockManager 拉取数据块（[BlockId](BlockId.md)），再向远程 BlockManager 请求。`get` 返回 [BlockResult](#BlockResult)，或者返回 `None`，表示“数据块不可用”。

---

在内部，`get` 尝试[从本地 BlockManager 拉取数据块](#getLocalValues)。如果找到，`get` 会记录如下 INFO 日志，并返回 `BlockResult`。

```text
Found block [blockId] locally
```

但如果在本地没有找到该数据块，`get` 会尝试[从远程 BlockManager 拉取数据块](#getRemoteValues)。如果拉取成功，`get` 会记录如下 INFO 日志，并返回 `BlockResult`。

```text
Found block [blockId] remotely
```

### <span id="getRemoteValues"> getRemoteValues { #getremotevalues }

```scala
getRemoteValues[T: ClassTag](
  blockId: BlockId): Option[BlockResult]
```

`getRemoteValues` 以一个 `bufferTransformer` 函数为参数执行 [getRemoteBlock](#getRemoteBlock)，该函数接收一个 `ManagedBuffer`，并执行以下操作：

* 请求 [SerializerManager](#serializerManager) 从 `ManagedBuffer` 的[输入流中反序列化出值](../serializer/SerializerManager.md#dataDeserializeStream)
* 用这些值（以及它们的总大小和读取方式 `Network`）创建一个 `BlockResult`

## <span id="getRemoteBytes"> 从远程 BlockManager 拉取数据块字节 { #fetching-block-bytes-from-remote-block-managers }

```scala
getRemoteBytes(
  blockId: BlockId): Option[ChunkedByteBuffer]
```

`getRemoteBytes` 以一个 `bufferTransformer` 函数为参数执行 [getRemoteBlock](#getRemoteBlock)，该函数接收一个 `ManagedBuffer`，并创建一个 `ChunkedByteBuffer`。

以下情况会使用 `getRemoteBytes`：

* 调用 `TorrentBroadcast` 的 [readBlocks](../broadcast-variables/TorrentBroadcast.md#readBlocks) 时
* 调用 `TaskResultGetter` 的 [enqueueSuccessfulTask](../scheduler/TaskResultGetter.md#enqueueSuccessfulTask) 时

## <span id="getRemoteBlock"> 拉取远程数据块 { #fetching-remote-block }

```scala
getRemoteBlock[T](
  blockId: BlockId,
  bufferTransformer: ManagedBuffer => T): Option[T]
```

[getRemoteValues](#getRemoteValues) 和 [getRemoteBytes](#getRemoteBytes) 会使用 `getRemoteBlock`。

`getRemoteBlock` 会记录如下 DEBUG 日志：

```text
Getting remote block [blockId]
```

`getRemoteBlock` 以 [BlockManagerId](#blockManagerId) 的主机为参数，从 [BlockManagerMaster](#master) 获取输入的 [BlockId](BlockId.md) 的[位置和状态](BlockManagerMaster.md#getLocationsAndStatus)。

如果有位置，`getRemoteBlock` 会确定数据块的大小，即 `diskSize` 和 `memSize` 中的较大者。`getRemoteBlock` 尝试[从同一主机上另一个 executor 的本地目录读取该数据块](#readDiskBlockFromSameHostExecutor)，并记录如下 INFO 日志：

```text
Read [blockId] from the disk of a same host executor is [successful|failed].
```

如果在所有本地目录中都找不到该数据块，`getRemoteBlock` 会执行 [fetchRemoteManagedBuffer](#fetchRemoteManagedBuffer)。

如果 [BlockManagerMaster](#master) 没有返回任何位置，`getRemoteBlock` 会记录如下 DEBUG 日志：

### <span id="readDiskBlockFromSameHostExecutor"> readDiskBlockFromSameHostExecutor { #readdiskblockfromsamehostexecutor }

```scala
readDiskBlockFromSameHostExecutor(
  blockId: BlockId,
  localDirs: Array[String],
  blockSize: Long): Option[ManagedBuffer]
```

`readDiskBlockFromSameHostExecutor`……FIXME

### <span id="fetchRemoteManagedBuffer"> fetchRemoteManagedBuffer { #fetchremotemanagedbuffer }

```scala
fetchRemoteManagedBuffer(
  blockId: BlockId,
  blockSize: Long,
  locationsAndStatus: BlockManagerMessages.BlockLocationsAndStatus): Option[ManagedBuffer]
```

`fetchRemoteManagedBuffer`……FIXME

### <span id="sortLocations"> sortLocations { #sortlocations }

```scala
sortLocations(
  locations: Seq[BlockManagerId]): Seq[BlockManagerId]
```

`sortLocations`……FIXME

### <span id="preferExecutors"> preferExecutors { #preferexecutors }

```scala
preferExecutors(
  locations: Seq[BlockManagerId]): Seq[BlockManagerId]
```

`preferExecutors`……FIXME

### <span id="readDiskBlockFromSameHostExecutor"> readDiskBlockFromSameHostExecutor { #readdiskblockfromsamehostexecutor_1 }

```scala
readDiskBlockFromSameHostExecutor(
  blockId: BlockId,
  localDirs: Array[String],
  blockSize: Long): Option[ManagedBuffer]
```

`readDiskBlockFromSameHostExecutor`……FIXME

## <span id="futureExecutionContext"> ExecutionContextExecutorService { #executioncontextexecutorservice }

`BlockManager` 使用 Scala 的 [ExecutionContextExecutorService]({{ scala.api }}/scala/concurrent/ExecutionContextExecutorService.html)，在前缀为 **block-manager-future**、最多 128 个线程的线程池上异步执行 *FIXME*。

## <span id="BlockEvictionHandler"> BlockEvictionHandler { #blockevictionhandler }

`BlockManager` 是一种 [BlockEvictionHandler](BlockEvictionHandler.md)，可以[从内存中删除数据块](#dropFromMemory)，必要时把它存到磁盘上。

## <span id="shuffleClient"><span id="externalShuffleServiceEnabled"> ShuffleClient 与外部 Shuffle 服务 { #shuffleclient-and-external-shuffle-service }

!!! danger Outdated
    FIXME `ShuffleClient` 和 `ExternalShuffleClient` 已经废弃，取而代之的是 [BlockStoreClient](BlockStoreClient.md) 和 [ExternalBlockStoreClient](ExternalBlockStoreClient.md)。

`BlockManager` 管理 `ShuffleClient` 的生命周期：

* [创建](#creating-instance) BlockManager 时创建它

* 调用 BlockManager 的 [initialize](#initialize) 时初始化它，并可能[向外部 shuffle 服务器注册](#registerWithExternalShuffleServer)

* 调用 BlockManager 的 [stop](#stop) 时关闭它

根据配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled)，`ShuffleClient` 可以是 `ExternalShuffleClient`，也可以是给定的 [BlockTransferService](#blockTransferService)。启用该属性时，BlockManager 使用 `ExternalShuffleClient`。

其他 Spark 服务可以通过值 `shuffleClient` 获取该 `ShuffleClient`。请求 BlockStoreShuffleReader [为 reduce 任务读取合并后的键值记录](../shuffle/BlockStoreShuffleReader.md#read)时，会使用它。

获取 [shuffle 指标](#shuffleMetricsSource)时，BlockManager 只是向 `ShuffleClient` 请求这些指标。

## <span id="rpcEnv"> BlockManager 与 RpcEnv { #blockmanager-and-rpcenv }

[创建](#creating-instance) `BlockManager` 时会传入一个 [RpcEnv](../rpc/RpcEnv.md)。

该 `RpcEnv` 用于设置 [BlockManagerSlaveEndpoint](#slaveEndpoint)。

## <span id="blockInfoManager"> BlockInfoManager { #blockinfomanager }

[创建](#creating-instance) `BlockManager` 时，它会创建一个 [BlockInfoManager](BlockInfoManager.md)。

调用 `BlockManager` 的 [stop](#stop) 时，它会调用 `BlockInfoManager` 的 [clear](BlockInfoManager.md#clear)。

`BlockManager` 使用该 `BlockInfoManager` 创建 [MemoryStore](#memoryStore)。

`BlockManager` 在执行以下操作时使用该 `BlockInfoManager`：

* [reportAllBlocks](#reportAllBlocks)

* [getStatus](#getStatus)

* [getMatchingBlockIds](#getMatchingBlockIds)

* [getLocalValues](#getLocalValues) 和 [getLocalBytes](#getLocalBytes)

* [doPut](#doPut)

* [replicateBlock](#replicateBlock)

* [dropFromMemory](#dropFromMemory)

* [removeRdd](#removeRdd), [removeBroadcast](#removeBroadcast), [removeBlock](#removeBlock), [removeBlockInternal](#removeBlockInternal)

* [downgradeLock](#downgradeLock), [releaseLock](#releaseLock), [registerTask](#registerTask), [releaseAllLocksForTask](#releaseAllLocksForTask)

## <span id="master"> BlockManager 与 BlockManagerMaster { #blockmanager-and-blockmanagermaster }

[创建](#creating-instance) `BlockManager` 时会传入一个 [BlockManagerMaster](BlockManagerMaster.md)。

## <span id="BlockDataManager"> 作为 BlockDataManager 的 BlockManager { #blockmanager-as-blockdatamanager }

`BlockManager` 是一种 [BlockDataManager](BlockDataManager.md)。

## <span id="mapOutputTracker"> BlockManager 与 MapOutputTracker { #blockmanager-and-mapoutputtracker }

[创建](#creating-instance) `BlockManager` 时会传入一个 [MapOutputTracker](../scheduler/MapOutputTracker.md)。

## <span id="executorId"> Executor ID { #executor-id }

[创建](#creating-instance) `BlockManager` 时会传入一个 Executor ID。

Executor ID 是以下之一：

* 对于 driver，是 **driver**（`SparkContext.DRIVER_IDENTIFIER`）

* 对于 [CoarseGrainedExecutorBackend](../executor/CoarseGrainedExecutorBackend.md) executor，是命令行参数 [--executor-id](../executor/CoarseGrainedExecutorBackend.md#executor-id) 的值

## <span id="slaveEndpoint"> RPC 端点 BlockManagerEndpoint { #blockmanagerendpoint-rpc-endpoint }

`BlockManager` 请求 [RpcEnv](#rpcEnv) 以名称 `BlockManagerEndpoint[ID]` [注册](../rpc/RpcEnv.md#setupEndpoint)一个 [BlockManagerSlaveEndpoint](BlockManagerSlaveEndpoint.md)。

调用 `BlockManager` 的 [initialize](#initialize) 和 [reregister](#reregister) 时，会使用该 RPC 端点，把 executor 上的 `BlockManager` 注册到 driver 上的 [BlockManagerMaster](#master)。

调用 `BlockManager` 的 [stop](#stop) 时，会请求 [RpcEnv](#rpcEnv) [停止该引用](../rpc/RpcEnv.md#stop)，从而停止该端点。

## <span id="SparkEnv"> 访问 BlockManager { #accessing-blockmanager }

在 driver 和 executor 上，可以通过 [SparkEnv](../SparkEnv.md#blockManager) 获取 `BlockManager`。

```text
import org.apache.spark.SparkEnv
val bm = SparkEnv.get.blockManager

scala> :type bm
org.apache.spark.storage.BlockManager
```

## <span id="blockStoreClient"> BlockStoreClient { #blockstoreclient }

`BlockManager` 使用 [BlockStoreClient](BlockStoreClient.md) 读取其他 executor 的数据块。给定了 [ExternalBlockStoreClient](#externalBlockStoreClient) 且使用外部 shuffle 服务时，它就是该 ExternalBlockStoreClient；否则是 [BlockTransferService](#blockTransferService)，直接连接其他 executor。

以下情况会使用该 `BlockStoreClient`：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的键值对](../shuffle/BlockStoreShuffleReader.md#read)时
* [初始化](#initialize) `BlockManager` 时，用于创建 [HostLocalDirManager](#hostLocalDirManager)
* 作为 [shuffleMetricsSource](#shuffleMetricsSource)
* 使用外部 shuffle 服务器且定义了 [ExternalBlockStoreClient](#externalBlockStoreClient) 时，用于 [registerWithExternalShuffleServer](#registerWithExternalShuffleServer)

## <span id="blockTransferService"> BlockTransferService { #blocktransferservice }

[创建](#creating-instance) `BlockManager` 时会传入一个 [BlockTransferService](BlockTransferService.md)。

!!! note
    `BlockTransferService` 只有一个具体实现，即 [NettyBlockTransferService](NettyBlockTransferService.md)；即使存在其他实现，似乎也没有办法重新配置 Apache Spark 来使用它。

请求 `BlockManager` [从远程 BlockManager 拉取数据块](#getRemoteBytes)以及[把数据块复制到远程 BlockManager](#replicate) 时，会使用 `BlockTransferService`。

除非指定了 [ExternalBlockStoreClient](#externalBlockStoreClient)，否则 `BlockTransferService` 会用作 [BlockStoreClient](#blockStoreClient)。

`BlockTransferService` 会用该 [BlockManager](#initialize) [初始化](BlockTransferService.md#init)。

调用 `BlockManager` 的 [stop](#stop) 时，会[关闭](BlockTransferService.md#close) `BlockTransferService`。

## <span id="shuffleManager"> ShuffleManager { #shufflemanager }

[创建](#creating-instance) `BlockManager` 时会传入一个 [ShuffleManager](../shuffle/ShuffleManager.md)。

`BlockManager` 在以下场景使用该 `ShuffleManager`：

* 针对 shuffle 数据块[获取数据块内容](#getBlockData)

* [获取非 shuffle 数据块的内容](#getLocalBytes)（实际上仍针对 shuffle 数据块）

* 在启用了 [externalShuffleServiceEnabled](#externalShuffleServiceEnabled) 的 executor 上[初始化](#initialize)时，[向本地外部 shuffle 服务注册 executor](#registerWithExternalShuffleServer)

## <span id="memoryStore"> MemoryStore { #memorystore }

[创建](#creating-instance) `BlockManager` 时，它会用 [BlockInfoManager](#blockInfoManager)、[SerializerManager](#serializerManager)、[MemoryManager](#memoryManager)，以及作为 [BlockEvictionHandler](BlockEvictionHandler.md) 的自身，创建一个 [MemoryStore](MemoryStore.md)。

![MemoryStore 与 BlockManager](../images/storage/MemoryStore-BlockManager.png)

`BlockManager` 请求 [MemoryManager](#memoryManager) [使用](../memory/MemoryManager.md#setMemoryStore)该 `MemoryStore`。

`BlockManager` 在以下场景使用该 `MemoryStore`：

* [getStatus](#getStatus) 和 [getCurrentBlockStatus](#getCurrentBlockStatus)

* [getLocalValues](#getLocalValues)

* [doGetLocalBytes](#doGetLocalBytes)

* [doPutBytes](#doPutBytes) 和 [doPutIterator](#doPutIterator)

* [maybeCacheDiskBytesInMemory](#maybeCacheDiskBytesInMemory) 和 [maybeCacheDiskValuesInMemory](#maybeCacheDiskValuesInMemory)

* [dropFromMemory](#dropFromMemory)

* [removeBlockInternal](#removeBlockInternal)

调用 `BlockManager` 的 [stop](#stop) 时，会调用 `MemoryStore` 的 [clear](MemoryStore.md#clear)。

其他 Spark 服务可以通过私有引用 `memoryStore` 获取该 `MemoryStore`。

```scala
import org.apache.spark.SparkEnv
SparkEnv.get.blockManager.memoryStore
```

调用 `Task` 的 [run](../scheduler/Task.md#run) 时，会通过引用 `SparkEnv.get.blockManager.memoryStore` 使用该 `MemoryStore`：任务刚执行完毕时，会请求 `MemoryStore` [释放展开内存](MemoryStore.md#releaseUnrollMemoryForThisTask)。

## <span id="diskStore"> DiskStore { #diskstore }

[创建](#creating-instance) `BlockManager` 时，它会用 [DiskBlockManager](#diskBlockManager) 创建一个 [DiskStore](DiskStore.md)。

![DiskStore 与 BlockManager](../images/storage/DiskStore-BlockManager.png)

`BlockManager` 在执行以下操作时使用该 `DiskStore`：

* [getStatus](#getStatus)
* [getCurrentBlockStatus](#getCurrentBlockStatus)
* [getLocalValues](#getLocalValues)
* [doGetLocalBytes](#doGetLocalBytes)
* [doPutIterator](#doPutIterator)
* [dropFromMemory](#dropFromMemory)
* [removeBlockInternal](#removeBlockInternal)

以下情况会使用 `DiskStore`：

* 调用 `ByteBufferBlockStoreUpdater` 的 [saveToDiskStore](ByteBufferBlockStoreUpdater.md#saveToDiskStore) 时
* 调用 `TempFileBasedBlockStoreUpdater` 的 [blockData](TempFileBasedBlockStoreUpdater.md#blockData) 和 [saveToDiskStore](TempFileBasedBlockStoreUpdater.md#saveToDiskStore) 时

## <span id="metrics"> 性能指标 { #performance-metrics }

BlockManager 使用 [BlockManagerSource](BlockManagerSource.md)，以名称 **BlockManager** 上报指标。

## <span id="getPeers"> getPeers { #getpeers }

```scala
getPeers(
  forceFetch: Boolean): Seq[BlockManagerId]
```

`getPeers`……FIXME

调用 `BlockManager` 的 [replicateBlock](#replicateBlock) 和 [replicate](#replicate) 时，会使用 `getPeers`。

## <span id="releaseAllLocksForTask"> 释放任务的所有锁 { #releasing-all-locks-for-task }

```scala
releaseAllLocksForTask(
  taskAttemptId: Long): Seq[BlockId]
```

`releaseAllLocksForTask`……FIXME

`TaskRunner` 的 [run](../executor/TaskRunner.md#run) 会在任务结束时调用 `releaseAllLocksForTask`。

## <span id="stop"> 停止 BlockManager { #stopping-blockmanager }

```scala
stop(): Unit
```

`stop`……FIXME

调用 `SparkEnv` 的 [stop](../SparkEnv.md#stop) 时，会使用 `stop`。

## <span id="getMatchingBlockIds"> 获取（满足给定过滤条件的）已有数据块的 ID { #getting-ids-of-existing-blocks-for-a-given-filter }

```scala
getMatchingBlockIds(
  filter: BlockId => Boolean): Seq[BlockId]
```

`getMatchingBlockIds`……FIXME

请求 `BlockManagerSlaveEndpoint` [处理 GetMatchingBlockIds 消息](BlockManagerSlaveEndpoint.md#GetMatchingBlockIds)时，会使用 `getMatchingBlockIds`。

## <span id="getLocalValues"> 获取本地数据块 { #getting-local-block }

```scala
getLocalValues(
  blockId: BlockId): Option[BlockResult]
```

`getLocalValues` 会记录如下 DEBUG 日志：

```text
Getting local block [blockId]
```

`getLocalValues` [获取 `blockId` 的读锁](BlockInfoManager.md#lockForReading)。

如果没有找到数据块 `blockId`，会记录如下 DEBUG 日志，并且 `getLocalValues` 返回“空”（即 `NONE`）。

```text
Block [blockId] was not found
```

如果找到了数据块 `blockId`，会记录如下 DEBUG 日志：

```text
Level for block [blockId] is [level]
```

如果数据块 `blockId` 的存储级别使用内存，且[已在 `MemoryStore` 中登记](MemoryStore.md#contains)，`getLocalValues` 会返回一个 [BlockResult](#BlockResult)，读取方式为 `Memory`，迭代器是一个 `CompletionIterator`，它包装的是：

1. 对于“反序列化”持久化级别，是 [`MemoryStore` 中 `blockId` 的值迭代器](MemoryStore.md#getValues)。
1. 对于“序列化”持久化级别，是 [`SerializerManager` 根据 `blockId` 对数据流进行反序列化后](serializer:SerializerManager.md#dataDeserializeStream)得到的迭代器，该数据流来自[数据块 `blockId` 的字节](MemoryStore.md#getBytes)。

以下情况会使用 `getLocalValues`：

* 调用 `TorrentBroadcast` 的 [readBroadcastBlock](../broadcast-variables/TorrentBroadcast.md#readBroadcastBlock) 时

* 调用 `BlockManager` 的 [get](#get) 和 [getOrElseUpdate](#getOrElseUpdate) 时

### <span id="maybeCacheDiskValuesInMemory"> maybeCacheDiskValuesInMemory { #maybecachediskvaluesinmemory }

```scala
maybeCacheDiskValuesInMemory[T](
  blockInfo: BlockInfo,
  blockId: BlockId,
  level: StorageLevel,
  diskIterator: Iterator[T]): Iterator[T]
```

`maybeCacheDiskValuesInMemory`……FIXME

## <span id="getBlockData"> 获取数据块内容 { #retrieving-block-data }

```scala
getBlockData(
  blockId: BlockId): ManagedBuffer
```

`getBlockData` 是 [BlockDataManager](BlockDataManager.md#getBlockData) 抽象的一部分。

对于 shuffle 的 [BlockId](BlockId.md)（即 ShuffleBlockId），getBlockData 从 [ShuffleManager](#shuffleManager) 获取 [ShuffleBlockResolver](../shuffle/ShuffleManager.md#shuffleBlockResolver)，再调用它的 [getBlockData](../shuffle/ShuffleBlockResolver.md#getBlockData)。

否则，getBlockData 针对给定的 BlockId 执行 [getLocalBytes](#getLocalBytes)。

如果找到，getBlockData 会用 [BlockInfoManager](#blockInfoManager)、输入的 BlockId、取到的 BlockData，并启用 dispose 标志，创建一个新的 BlockManagerManagedBuffer。

如果没有找到，getBlockData 会[通知 BlockManagerMaster](#reportBlockStatus) 找不到该数据块（master 不应再认为该 executor 上有这个数据块），并抛出 BlockNotFoundException。

!!! note

    `getBlockData` 针对 shuffle 数据块，或者 BlockManagerMaster 知道该 executor 确实拥有的本地数据块执行（除非 BlockManagerMaster 的信息已过时）。

## <span id="getLocalBytes"> 获取非 shuffle 本地数据块的内容 { #retrieving-non-shuffle-local-block-data }

```scala
getLocalBytes(
  blockId: BlockId): Option[BlockData]
```

`getLocalBytes`……FIXME

以下情况会使用 `getLocalBytes`：

* 调用 `TorrentBroadcast` 的 [readBlocks](../broadcast-variables/TorrentBroadcast.md#readBlocks) 时
* 从 `BlockManager` 获取非 shuffle 数据块的[数据块内容](#getBlockData)时

## <span id="putBlockData"> 在本地存储数据块内容 { #storing-block-data-locally }

```scala
putBlockData(
  blockId: BlockId,
  data: ManagedBuffer,
  level: StorageLevel,
  classTag: ClassTag[_]): Boolean
```

`putBlockData` 是 [BlockDataManager](BlockDataManager.md#putBlockData) 抽象的一部分。

`putBlockData` 以给定 `ManagedBuffer` 的 Java NIO `ByteBuffer` 为参数，执行 [putBytes](#putBytes)。

## <span id="putBytes"> 在本地存储数据块（ByteBuffer） { #storing-block-bytebuffer-locally }

```scala
putBytes(
  blockId: BlockId,
  bytes: ChunkedByteBuffer,
  level: StorageLevel,
  tellMaster: Boolean = true): Boolean
```

`putBytes` 创建一个 [ByteBufferBlockStoreUpdater](ByteBufferBlockStoreUpdater.md)，再请求它[存储这些字节](BlockStoreUpdater.md#save)。

以下情况会使用 `putBytes`：

* 请求 `BlockManager` [在本地存储数据块内容](#putBlockData)时
* 调用 `TaskRunner` 的 [run](../executor/TaskRunner.md#run-result-sent-via-blockmanager)，且结果大小超过 [maxDirectResultSize](../executor/Executor.md#maxDirectResultSize) 时
* 调用 `TorrentBroadcast` 的 [writeBlocks](../broadcast-variables/TorrentBroadcast.md#writeBlocks) 和 [readBlocks](../broadcast-variables/TorrentBroadcast.md#readBlocks) 时

### <span id="doPutBytes"> doPutBytes { #doputbytes }

```scala
doPutBytes[T](
  blockId: BlockId,
  bytes: ChunkedByteBuffer,
  level: StorageLevel,
  classTag: ClassTag[T],
  tellMaster: Boolean = true,
  keepReadLock: Boolean = false): Boolean
```

`doPutBytes` 调用内部辅助方法 [doPut](#doPut)，并传入一个接收 `BlockInfo` 并执行上传的函数。

在该函数中，如果[存储级别 `level`](StorageLevel.md) 的副本数大于 1，它会立即在一个单独的线程（来自线程池 `futureExecutionContext`）上开始数据块 `blockId` 的[复制](#replicate)。复制使用输入的 `bytes` 和存储级别 `level`。

对于使用内存的存储级别，该函数会检查存储级别 `level` 是否为反序列化形式。如果是，``BlockManager`` 的 [`SerializerManager` 把 `bytes` 反序列化为值的迭代器](../serializer/SerializerManager.md#dataDeserializeStream)，再由 [`MemoryStore` 存储](MemoryStore.md#putIteratorAsValues)。但如果存储级别 `level` 不是反序列化形式，该函数会请求 [`MemoryStore` 存储这些字节](MemoryStore.md#putBytes)

如果存储没有成功，且存储级别使用磁盘，会记录如下 WARN 日志：

```text
Persisting block [blockId] to disk instead.
```

然后由 [`DiskStore` 存储这些字节](DiskStore.md#putBytes)。

!!! note

    对于存储级别同时使用内存和磁盘的数据块，只有当 [MemoryStore](MemoryStore.md) 存储失败时，才会请求 [DiskStore](DiskStore.md) 存储该数据块的字节。

如果存储级别只使用磁盘，则由 [`DiskStore` 存储这些字节](DiskStore.md#putBytes)。

`doPutBytes` 获取[当前数据块状态](#getCurrentBlockStatus)；如果数据块存储成功，且需要让 driver 知道（`tellMaster`），该函数会[向 driver 上报数据块当前的存储状态](#reportBlockStatus)。仅当在可以获取 `TaskContext` 的任务中执行时，才会[用更新后的数据块状态更新当前 `TaskContext` 的指标](../executor/TaskMetrics.md)。

会记录如下 DEBUG 日志：

```text
Put block [blockId] locally took [time] ms
```

对于副本数大于 `1` 的数据块，该函数会等待之前的异步复制完成。

`doPutBytes` 的最终结果就是之前计算出的数据块存储是否成功。

!!! note

    只有调用 BlockManager 的 [putBytes](#putBytes) 时，才会使用 `doPutBytes`。

## <span id="doPut"> 存入新数据块 { #putting-new-block }

```scala
doPut[T](
  blockId: BlockId,
  level: StorageLevel,
  classTag: ClassTag[_],
  tellMaster: Boolean,
  keepReadLock: Boolean)(putBody: BlockInfo => Option[T]): Option[T]
```

`doPut` 要求给定的 [StorageLevel](StorageLevel.md) [有效](StorageLevel.md#isValid)。

`doPut` 创建一个新的 [BlockInfo](BlockInfo.md)，并向 [BlockInfoManager](#blockInfoManager) 请求[该数据块的写锁](BlockInfoManager.md#lockNewBlockForWriting)。

`doPut` 以该 `BlockInfo` 为参数，执行给定的 `putBody` 函数。

如果 `putBody` 函数的结果是 `None`，则认为数据块保存成功。

保存成功时，`doPut` 根据给定的 `keepReadLock` 标志，调用 [BlockInfoManager](#blockInfoManager) 的 [downgradeLock](BlockInfoManager.md#downgradeLock)（`true` 时）或 [unlock](BlockInfoManager.md#unlock)（`false` 时）。

保存失败时（即 `putBody` 返回了某个值），`doPut` 会执行 [removeBlockInternal](#removeBlockInternal)，并记录如下 WARN 日志：

```text
Putting block [blockId] failed
```

最后，`doPut` 会记录如下 DEBUG 日志：

```text
Putting block [blockId] [withOrWithout] replication took [usedTime] ms
```

以下情况会使用 `doPut`：

* 调用 `BlockStoreUpdater` 的 [save](BlockStoreUpdater.md#save) 时
* 调用 `BlockManager` 的 [doPutIterator](#doPutIterator) 时

## <span id="removeBlock"> 移除数据块 { #removing-block }

```scala
removeBlock(
  blockId: BlockId,
  tellMaster: Boolean = true): Unit
```

`removeBlock` 会记录如下 DEBUG 日志：

```text
Removing block [blockId]
```

`removeBlock` 向 [BlockInfoManager](#blockInfoManager) 请求该[数据块](BlockId.md)的[写锁](BlockInfoManager.md#lockForWriting)。

获得该数据块的写锁后，`removeBlock` 执行 [removeBlockInternal](#removeBlockInternal)；只有当输入的 `tellMaster` 标志和数据块自身的 [tellMaster](BlockInfo.md#tellMaster) 都开启时，才开启 `tellMaster` 标志。

最后，`removeBlock` 以一个空的 `BlockStatus` 为参数，执行 [addUpdatedBlockStatusToTaskMetrics](#addUpdatedBlockStatusToTaskMetrics)。

---

如果该数据块已不存在（`None`），`removeBlock` 会记录如下 WARN 日志：

```text
Asked to remove block [blockId], which does not exist
```

---

以下情况会使用 `removeBlock`：

* 调用 `BlockManager` 的 [handleLocalReadFailure](#handleLocalReadFailure)、[removeRdd](#removeRdd)、[removeBroadcast](#removeBroadcast) 时
* 请求 `BlockManagerDecommissioner` [迁移数据块](BlockManagerDecommissioner.md#migrateBlock)时
* 请求 `BlockManagerStorageEndpoint` [处理 RemoveBlock 消息](BlockManagerStorageEndpoint.md#RemoveBlock)时

## <span id="removeRdd"> 移除 RDD 数据块 { #removing-rdd-blocks }

```scala
removeRdd(
  rddId: Int): Int
```

`removeRdd` 移除属于 RDD `rddId` 的所有数据块。

它会记录如下 INFO 日志：

```text
Removing RDD [rddId]
```

然后，它从 [BlockInfoManager](BlockInfoManager.md) 获取 RDD 数据块，并[从内存和磁盘中移除它们](#removeBlock)，不通知 driver。

最终结果是移除的数据块数量。

!!! note

    [`BlockManagerSlaveEndpoint` 处理 `RemoveRdd` 消息时](BlockManagerSlaveEndpoint.md#RemoveRdd)会使用它。

## <span id="removeBroadcast"> 移除广播变量的所有数据块 { #removing-all-blocks-of-broadcast-variable }

```scala
removeBroadcast(broadcastId: Long, tellMaster: Boolean): Int
```

`removeBroadcast` 移除输入的广播变量 `broadcastId` 的所有数据块。

在内部，它首先记录如下 DEBUG 日志：

```text
Removing broadcast [broadcastId]
```

然后，它从 [BlockInfoManager](BlockInfoManager.md) 获取属于广播变量 `broadcastId` 的所有 [BroadcastBlockId](BlockId.md#BroadcastBlockId) 对象，并[从内存和磁盘中移除它们](#removeBlock)。

最终结果是移除的数据块数量。

!!! note

    [`BlockManagerSlaveEndpoint` 处理 `RemoveBroadcast` 消息时](BlockManagerSlaveEndpoint.md#RemoveBroadcast)会使用它。

## <span id="shuffleServerId"> 外部 Shuffle 服务器的地址 { #external-shuffle-servers-address }

```scala
shuffleServerId: BlockManagerId
```

调用 `BlockManager` 的 [initialize](#initialize) 时，如果[启用](#externalShuffleServiceEnabled)了 [外部 Shuffle 服务](../external-shuffle-service/index.md)，它会记录外部 Shuffle 服务的位置（[BlockManagerId](BlockManagerId.md)）；否则直接使用[未启用外部 shuffle 服务时的 BlockManagerId](#blockManagerId)。

该 `BlockManagerId` 用于[向本地外部 shuffle 服务注册 executor](#registerWithExternalShuffleServer)。

以下情况会把该 `BlockManagerId` 用作 [shuffle map 输出](../scheduler/MapStatus.md)的位置：

* 请求 `BypassMergeSortShuffleWriter` [把分区记录写入 shuffle 文件](../shuffle/BypassMergeSortShuffleWriter.md#write)时
* 请求 `UnsafeShuffleWriter` [关闭并写入输出数据](../shuffle/UnsafeShuffleWriter.md#closeAndWriteOutput)时
* 请求 `SortShuffleWriter` [写入输出数据](../shuffle/SortShuffleWriter.md#write)时

## <span id="getStatus"> getStatus { #getstatus }

```scala
getStatus(
  blockId: BlockId): Option[BlockStatus]
```

`getStatus`……FIXME

请求 `BlockManagerSlaveEndpoint` 处理 [GetBlockStatus](BlockManagerSlaveEndpoint.md#GetBlockStatus) 消息时，会使用 `getStatus`。

## <span id="reregister"> 向 driver 重新注册 BlockManager { #re-registering-blockmanager-with-driver }

```scala
reregister(): Unit
```

`reregister` 会记录如下 INFO 日志：

```text
BlockManager [blockManagerId] re-registering with master
```

`reregister` 请求 [BlockManagerMaster](#master) [注册该 BlockManager](BlockManagerMaster.md#registerBlockManager)。

最后，`reregister` 执行 [reportAllBlocks](#reportAllBlocks)。

以下情况会使用 `reregister`：

* 调用 `Executor` 的 [reportHeartBeat](../executor/Executor.md#reportHeartBeat)，且被告知需要重新注册时
* 调用 `BlockManager` 的 [asyncReregister](#asyncReregister) 时

### <span id="reportAllBlocks"> 上报所有数据块 { #reporting-all-blocks }

```scala
reportAllBlocks(): Unit
```

`reportAllBlocks` 会记录如下 INFO 日志：

```text
Reporting [n] blocks to the master.
```

对于 [BlockInfoManager](#blockInfoManager) 中的[所有数据块](BlockInfoManager.md#entries)，`reportAllBlocks` 执行 [getCurrentBlockStatus](#getCurrentBlockStatus)，并针对[由 master 跟踪的数据块](BlockInfo.md#tellMaster)执行 [tryToReportBlockStatus](#tryToReportBlockStatus)。

如果任一数据块的状态上报失败，`reportAllBlocks` 会记录如下 ERROR 日志并退出：

```text
Failed to report [blockId] to master; giving up.
```

## <span id="getCurrentBlockStatus"> 计算数据块的当前状态 { #calculate-current-block-status }

```scala
getCurrentBlockStatus(
  blockId: BlockId,
  info: BlockInfo): BlockStatus
```

`getCurrentBlockStatus` 返回数据块 `BlockId` 当前的 `BlockStatus`，其中包含该数据块当前的 [StorageLevel](StorageLevel.md)、内存大小和磁盘大小。它借助 [MemoryStore](MemoryStore.md) 和 [DiskStore](DiskStore.md) 获取大小及其他信息。

!!! note

    构建 `BlockStatus` 所需的大部分信息已在 `BlockInfo` 中，只是它不一定反映 [MemoryStore](MemoryStore.md) 和 [DiskStore](DiskStore.md) 中的当前状态。

在内部，它通过输入的 [BlockInfo](BlockInfo.md) 了解数据块的存储级别。如果未设置存储级别（即 `null`），返回的 `BlockStatus` 采用[默认存储级别 `NONE`](StorageLevel.md)，内存大小和磁盘大小均为 `0`。

但如果设置了存储级别，`getCurrentBlockStatus` 会借助 [MemoryStore](MemoryStore.md) 和 [DiskStore](DiskStore.md) 检查数据块是否存储在其中，并分别获取它在各存储中的大小（使用它们的 `getSize`，否则视为 `0`）。

!!! note

    `BlockInfo` 表示使用内存或磁盘，但数据块尚未存入这些存储，或已从中移除，这种情况是允许的。该方法会给出当前状态。

[请求 executor 的 BlockManager 向 master 上报本地数据块的当前状态](#reregister)、[把数据块保存到存储中](#doPutBytes)、[只从内存中移除数据块](#dropFromMemory)或[同时从内存和磁盘中移除数据块](#removeBlock)时，会使用 `getCurrentBlockStatus`。

## <span id="reportBlockStatus"> 向 driver 上报数据块的当前存储状态 { #reporting-current-storage-status-of-block-to-driver }

```scala
reportBlockStatus(
  blockId: BlockId,
  status: BlockStatus,
  droppedMemorySize: Long = 0L): Unit
```

`reportBlockStatus` 执行 [tryToReportBlockStatus](#tryToReportBlockStatus)。

 如果被告知需要重新注册，`reportBlockStatus` 会记录如下 INFO 日志，然后[异步重新注册](#asyncReregister)：

```text
Got told to re-register updating block [blockId]
```

最后，`reportBlockStatus` 会记录如下 DEBUG 日志：

```text
Told master about block [blockId]
```

以下情况会使用 `reportBlockStatus`：

* 调用 `IndexShuffleBlockResolver` 的 [](../shuffle/IndexShuffleBlockResolver.md#putShuffleBlockAsStream) 时
* 调用 `BlockStoreUpdater` 的 [save](BlockStoreUpdater.md#save) 时
* 调用 `BlockManager` 的 [getLocalBlockData](#getLocalBlockData)、[doPutIterator](#doPutIterator)、[dropFromMemory](#dropFromMemory)、[removeBlockInternal](#removeBlockInternal) 时

## <span id="tryToReportBlockStatus"> 向 driver 上报数据块状态更新 { #reporting-block-status-update-to-driver }

```scala
tryToReportBlockStatus(
  blockId: BlockId,
  status: BlockStatus,
  droppedMemorySize: Long = 0L): Boolean
```

`tryToReportBlockStatus` 向 [BlockManagerMaster](#master) [上报数据块状态更新](BlockManagerMaster.md#updateBlockInfo)，并返回其响应。

以下情况会使用 `tryToReportBlockStatus`：

* 调用 `BlockManager` 的 [reportAllBlocks](#reportAllBlocks)、[reportBlockStatus](#reportBlockStatus) 时

## <span id="execution-context"> 执行上下文 { #execution-context }

**block-manager-future** 是用于……FIXME 的执行上下文

## <span id="ByteBuffer"> ByteBuffer { #bytebuffer }

Spark 中数据块的底层抽象是 `ByteBuffer`，它把数据块的大小限制在 2GB（`Integer.MAX_VALUE`，参见 [Why does FileChannel.map take up to Integer.MAX_VALUE of data?](http://stackoverflow.com/q/8076472/1305344) 和 [SPARK-1476 2GB limit in spark for blocks](https://issues.apache.org/jira/browse/SPARK-1476)）。这不仅影响正在使用的托管数据块，也影响 shuffle 数据块（即使 API 允许使用 `long`，内存映射的数据块仍限制在 2GB），以及基于字节数组输出流的序列化与反序列化。

## <span id="BlockResult"> BlockResult { #blockresult }

`BlockResult` 是已拉取数据块的元数据：

* <span id="BlockResult-data"> 数据（`Iterator[Any]`）
* <span id="BlockResult-readMethod"> [DataReadMethod](#DataReadMethod)
* <span id="BlockResult-bytes"> 大小（字节）

`BlockManager` 执行以下操作时，会创建并返回 `BlockResult`：

* [getOrElseUpdate](#getOrElseUpdate)
* [get](#get)
* [getLocalValues](#getLocalValues)
* [getRemoteValues](#getRemoteValues)

### <span id="DataReadMethod"> DataReadMethod { #datareadmethod }

`DataReadMethod` 描述[数据块内容](#BlockResult-data)的读取方式。

DataReadMethod | 来源
---------------|---------
 `Disk`    | [DiskStore](#diskStore)（[getLocalValues](#getLocalValues) 时）
 `Hadoop`  | _似乎未使用_
 `Memory`  | [MemoryStore](#memoryStore)（[getLocalValues](#getLocalValues) 时）
 `Network` | [远程 BlockManager](#getRemoteValues)（即 _网络_）

## <span id="registerTask"> 注册任务 { #registering-task }

```scala
registerTask(
  taskAttemptId: Long): Unit
```

`registerTask` 请求 [BlockInfoManager](#blockInfoManager) [注册给定的任务](BlockInfoManager.md#registerTask)。

`Task` 的 [run](../scheduler/Task.md#run) 会在任务开始时调用 `registerTask`。

## <span id="getDiskWriter"> 创建 DiskBlockObjectWriter { #creating-diskblockobjectwriter }

```scala
getDiskWriter(
  blockId: BlockId,
  file: File,
  serializerInstance: SerializerInstance,
  bufferSize: Int,
  writeMetrics: ShuffleWriteMetrics): DiskBlockObjectWriter
```

getDiskWriter 创建一个 [DiskBlockObjectWriter](DiskBlockObjectWriter.md)，其中参数 `syncWrites` 取自配置属性 [spark.shuffle.sync](../configuration-properties.md#spark.shuffle.sync)。

`getDiskWriter` 会使用 [SerializerManager](#serializerManager)。

以下情况会使用 `getDiskWriter`：

* 请求 `BypassMergeSortShuffleWriter` [写入（某个分区的）记录](../shuffle/BypassMergeSortShuffleWriter.md#write)时

* 调用 `ShuffleExternalSorter` 的 [writeSortedFile](../shuffle/ShuffleExternalSorter.md#writeSortedFile) 时

* 调用 `ExternalAppendOnlyMap` 的 [spillMemoryIteratorToDisk](../shuffle/ExternalAppendOnlyMap.md#spillMemoryIteratorToDisk) 时

* 调用 `ExternalSorter` 的 [spillMemoryIteratorToDisk](../shuffle/ExternalSorter.md#spillMemoryIteratorToDisk) 和 [writePartitionedFile](../shuffle/ExternalSorter.md#writePartitionedFile) 时

* 创建 [UnsafeSorterSpillWriter](../memory/UnsafeSorterSpillWriter.md) 时

## <span id="addUpdatedBlockStatusToTaskMetrics"> 在（当前任务的）TaskMetrics 中记录更新后的 BlockStatus { #recording-updated-blockstatus-in-taskmetrics-of-current-task }

```scala
addUpdatedBlockStatusToTaskMetrics(
  blockId: BlockId,
  status: BlockStatus): Unit
```

`addUpdatedBlockStatusToTaskMetrics` [获取活动的 `TaskContext`](../scheduler/TaskContext.md#get)（如果有），并在[该任务的 `TaskMetrics`](../scheduler/TaskContext.md#taskMetrics) 中[记录 `Block` 更新后的 `BlockStatus`](../executor/TaskMetrics.md#incUpdatedBlockStatuses)。

BlockManager 执行 [doPutBytes](#doPutBytes)（针对已成功存储的数据块）、[doPut](#doPut)、[doPutIterator](#doPutIterator)，[从内存中移除数据块](#dropFromMemory)（可能会将其溢写到磁盘），以及[从内存和磁盘中移除数据块](#removeBlock)时，会使用 `addUpdatedBlockStatusToTaskMetrics`。

## <span id="shuffleMetricsSource"> Shuffle 指标源 { #shuffle-metrics-source }

```scala
shuffleMetricsSource: Source
```

`shuffleMetricsSource` 用（[ BlockStoreClient](#blockStoreClient) 的）[shuffleMetrics](BlockStoreClient.md#shuffleMetrics) 和如下[源名称](ShuffleMetricsSource.md#sourceName)创建一个 [ShuffleMetricsSource](ShuffleMetricsSource.md)：

* 指定了 [ExternalBlockStoreClient](#externalBlockStoreClient) 时为 **ExternalShuffle**
* 否则为 **NettyBlockTransfer**

可以通过 [SparkEnv](../SparkEnv.md) 获取 `shuffleMetricsSource`：

```scala
env.blockManager.shuffleMetricsSource
```

以下情况会使用 `shuffleMetricsSource`：

* 在非本地模式（集群模式）下创建 [Executor](../executor/Executor.md) 时

## <span id="replicate"> 把数据块复制到对等节点 { #replicating-block-to-peers }

```scala
replicate(
  blockId: BlockId,
  data: BlockData,
  level: StorageLevel,
  classTag: ClassTag[_],
  existingReplicas: Set[BlockManagerId] = Set.empty): Unit
```

`replicate`……FIXME

调用 `BlockManager` 的 [doPutBytes](#doPutBytes)、[doPutIterator](#doPutIterator) 和 [replicateBlock](#replicateBlock) 时，会使用 `replicate`。

## <span id="replicateBlock"> replicateBlock { #replicateblock }

```scala
replicateBlock(
  blockId: BlockId,
  existingReplicas: Set[BlockManagerId],
  maxReplicas: Int): Unit
```

`replicateBlock`……FIXME

请求 `BlockManagerSlaveEndpoint` [处理 ReplicateBlock 消息](BlockManagerSlaveEndpoint.md#ReplicateBlock)时，会使用 `replicateBlock`。

## <span id="putIterator"> putIterator { #putiterator }

```scala
putIterator[T: ClassTag](
  blockId: BlockId,
  values: Iterator[T],
  level: StorageLevel,
  tellMaster: Boolean = true): Boolean
```

`putIterator`……FIXME

以下情况会使用 `putIterator`：

* 调用 `BlockManager` 的 [putSingle](#putSingle) 时

## <span id="putSingle"> putSingle { #putsingle }

```scala
putSingle[T: ClassTag](
  blockId: BlockId,
  value: T,
  level: StorageLevel,
  tellMaster: Boolean = true): Boolean
```

`putSingle`……FIXME

请求 `TorrentBroadcast` [写入数据块](../broadcast-variables/TorrentBroadcast.md#writeBlocks)以及调用其 [readBroadcastBlock](../broadcast-variables/TorrentBroadcast.md#readBroadcastBlock) 时，会使用 `putSingle`。

## <span id="doPutIterator"> doPutIterator { #doputiterator }

```scala
doPutIterator[T](
  blockId: BlockId,
  iterator: () => Iterator[T],
  level: StorageLevel,
  classTag: ClassTag[T],
  tellMaster: Boolean = true,
  keepReadLock: Boolean = false): Option[PartiallyUnrolledIterator[T]]
```

`doPutIterator` 以 [putBody](#doPutIterator-putBody) 函数为参数，执行 [doPut](#doPut)。

以下情况会使用 `doPutIterator`：

* 调用 `BlockManager` 的 [getOrElseUpdate](#getOrElseUpdate) 和 [putIterator](#putIterator) 时

### <span id="doPutIterator-putBody"> putBody { #putbody }

```scala
putBody: BlockInfo => Option[T]
```

如果给定的 [StorageLevel](StorageLevel.md) 表示[使用内存](StorageLevel.md#useMemory)存储，`putBody` 会根据该 `StorageLevel` 是否使用[反序列化](StorageLevel.md#deserialized)格式，分别调用 [MemoryStore](#memoryStore) 的 [putIteratorAsValues](MemoryStore.md#putIteratorAsValues) 或 [putIteratorAsBytes](MemoryStore.md#putIteratorAsBytes)。

如果（因可用内存不足）无法把数据块存入内存，`putBody` 会记录如下 WARN 日志，并退而使用 [DiskStore](#diskStore) [存储该数据块](DiskStore.md#put)。

```text
Persisting block [blockId] to disk instead.
```

如果给定的 [StorageLevel](StorageLevel.md) 表示只[使用磁盘](StorageLevel.md#useDisk)存储（[useMemory](StorageLevel.md#useMemory) 标志已禁用），`putBody` 会请求 [DiskStore](#diskStore) [存储该数据块](DiskStore.md#put)。

`putBody` [获取数据块的当前状态](#getCurrentBlockStatus)，并检查 `StorageLevel` 是否[有效](StorageLevel.md#isValid)，有效即表示数据块已成功存储。

如果数据块已成功存储，`putBody` 会[上报数据块状态](#reportBlockStatus)（仅当给定的 `tellMaster` 标志和关联的 [BlockInfo](BlockInfo.md) 的 [tellMaster](BlockInfo.md#tellMaster) 标志都要求上报时），并执行 [addUpdatedBlockStatusToTaskMetrics](#addUpdatedBlockStatusToTaskMetrics)。

`putBody` 会记录如下 DEBUG 日志：

```text
Put block [blockId] locally took [duration] ms
```

如果给定的 [StorageLevel](StorageLevel.md) 启用了[复制](StorageLevel.md#replication)（副本数大于 `1`），`putBody` 会执行 [doGetLocalBytes](#doGetLocalBytes)，并[（向其他 BlockManager）复制该数据块](#replicate)，然后记录如下 DEBUG 日志：

```text
Put block [blockId] remotely took [duration] ms
```

## <span id="doGetLocalBytes"> doGetLocalBytes { #dogetlocalbytes }

```scala
doGetLocalBytes(
  blockId: BlockId,
  info: BlockInfo): BlockData
```

`doGetLocalBytes`……FIXME

以下情况会使用 `doGetLocalBytes`：

* 调用 `BlockManager` 的 [getLocalBytes](#getLocalBytes)、[doPutIterator](#doPutIterator) 和 [replicateBlock](#replicateBlock) 时

## <span id="dropFromMemory"> 从内存中删除数据块 { #dropping-block-from-memory }

```scala
dropFromMemory(
  blockId: BlockId,
  data: () => Either[Array[T], ChunkedByteBuffer]): StorageLevel
```

`dropFromMemory` 会记录如下 INFO 日志：

```text
Dropping block [blockId] from memory
```

`dropFromMemory` 请求 [BlockInfoManager](#blockInfoManager) 断言该数据块已[加了写锁](BlockInfoManager.md#assertBlockIsLockedForWriting)，结果是返回一个 [BlockInfo](BlockInfo.md)，或者抛出 `SparkException`。

---

如果（根据给定的 `BlockInfo`）[当前存储级别](StorageLevel.md#useDisk)要求写入磁盘，且该数据块[尚不在](DiskStore.md#contains) [DiskStore](#diskStore) 中，`dropFromMemory` 会把它写入磁盘，并记录如下 INFO 日志：

```text
Writing block [blockId] to disk
```

`dropFromMemory` 根据给定的 `data` 是 `Array[T]` 还是 `ChunkedByteBuffer`，分别调用 [DiskStore](#diskStore) 的 [put](DiskStore.md#put) 或 [putBytes](DiskStore.md#putBytes)。

---

`dropFromMemory` 请求 [MemoryStore](#memoryStore) [移除该数据块](MemoryStore.md#remove)。如果在 [MemoryStore](#memoryStore) 中没有找到该数据块，`dropFromMemory` 会记录如下 WARN 日志：

```text
Block [blockId] could not be dropped from memory as it does not exist
```

`dropFromMemory` [获取数据块的当前状态](#getCurrentBlockStatus)，并在需要时（即 `BlockInfo` 的 [tellMaster](BlockInfo.md#tellMaster) 标志开启时）执行 [reportBlockStatus](#reportBlockStatus)。

如果数据块已更新（写入了磁盘或已从 `MemoryStore` 中移除），`dropFromMemory` 会执行 [addUpdatedBlockStatusToTaskMetrics](#addUpdatedBlockStatusToTaskMetrics)。

最后，`dropFromMemory` 返回（取自 `BlockStatus` 的）数据块当前 [StorageLevel](StorageLevel.md)。

---

`dropFromMemory` 是 [BlockEvictionHandler](BlockEvictionHandler.md#dropFromMemory) 抽象的一部分。

## <span id="releaseLock"> releaseLock 方法 { #releaselock-method }

```scala
releaseLock(
  blockId: BlockId,
  taskAttemptId: Option[Long] = None): Unit
```

releaseLock 请求 [BlockInfoManager](#blockInfoManager) [解锁给定的数据块](BlockInfoManager.md#unlock)。

releaseLock 是 [BlockDataManager](BlockDataManager.md#releaseLock) 抽象的一部分。

## <span id="putBlockDataAsStream"> putBlockDataAsStream { #putblockdataasstream }

```scala
putBlockDataAsStream(
  blockId: BlockId,
  level: StorageLevel,
  classTag: ClassTag[_]): StreamCallbackWithID
```

`putBlockDataAsStream` 是 [BlockDataManager](BlockDataManager.md#putBlockDataAsStream) 抽象的一部分。

`putBlockDataAsStream`……FIXME

## <span id="maxMemory"> 最大内存 { #maximum-memory }

`BlockManager` 最多可能使用的内存总量，取决于 [MemoryManager](#memoryManager)，并可能随时间变化。

可用于存储的[堆内](../memory/MemoryManager.md#maxOnHeapStorageMemory)和[堆外](../memory/MemoryManager.md#maxOffHeapStorageMemory)内存总量（以字节为单位）

## <span id="maxOffHeapMemory"> 最大堆外内存 { #maximum-off-heap-memory }

## <span id="maxOnHeapMemory"> 最大堆内内存 { #maximum-on-heap-memory }

## <span id="decommissionSelf"> decommissionSelf { #decommissionself }

```scala
decommissionSelf(): Unit
```

`decommissionSelf`……FIXME

以下情况会使用 `decommissionSelf`：

* 请求 `BlockManagerStorageEndpoint` [处理 DecommissionBlockManager 消息](BlockManagerStorageEndpoint.md#DecommissionBlockManager)时

## <span id="decommissionBlockManager"> decommissionBlockManager { #decommissionblockmanager }

```scala
decommissionBlockManager(): Unit
```

`decommissionBlockManager` 向 [BlockManagerStorageEndpoint](#storageEndpoint) 发送 `DecommissionBlockManager` 消息。

以下情况会使用 `decommissionBlockManager`：

* 调用 `CoarseGrainedExecutorBackend` 的 [decommissionSelf](../executor/CoarseGrainedExecutorBackend.md#decommissionSelf) 时

## <span id="storageEndpoint"> BlockManagerStorageEndpoint { #blockmanagerstorageendpoint }

```scala
storageEndpoint: RpcEndpointRef
```

`BlockManager` 在 [RpcEnv](#rpcEnv) 中以名称 `BlockManagerEndpoint[ID]` 设置一个 [RpcEndpointRef](../rpc/RpcEndpointRef.md)，消息处理器为 [BlockManagerStorageEndpoint](BlockManagerStorageEndpoint.md)。

## <span id="decommissioner"> BlockManagerDecommissioner { #blockmanagerdecommissioner }

```scala
decommissioner: Option[BlockManagerDecommissioner]
```

`BlockManager` 定义内部字段 `decommissioner`，用于保存 [BlockManagerDecommissioner](BlockManagerDecommissioner.md)。

默认情况下，`decommissioner` 未定义（`None`）。

调用 `BlockManager` 的 [decommissionSelf](#decommissionSelf) 时，它会创建并[启动](BlockManagerDecommissioner.md#start) `BlockManagerDecommissioner`。

[isDecommissioning](#isDecommissioning) 和 [lastMigrationInfo](#lastMigrationInfo) 会使用 `decommissioner`。

[停止](#stop)时，`BlockManager` 会调用 `BlockManagerDecommissioner` 的 [stop](BlockManagerDecommissioner.md#stop)。

## <span id="removeBlockInternal"> 从内存和磁盘中移除数据块 { #removing-block-from-memory-and-disk }

```scala
removeBlockInternal(
  blockId: BlockId,
  tellMaster: Boolean): Unit
```

如果开启了 `tellMaster`，`removeBlockInternal` 会请求 [BlockInfoManager](#blockInfoManager) [断言该数据块已加了写锁](BlockInfoManager.md#assertBlockIsLockedForWriting)，并记下[数据块的当前状态](#getCurrentBlockStatus)。否则，`removeBlockInternal` 不获取数据块的当前状态。

`removeBlockInternal` 请求 [MemoryStore](#memoryStore) [移除该数据块](MemoryStore.md#remove)。

`removeBlockInternal` 请求 [DiskStore](#diskStore) [移除该数据块](DiskStore.md#remove)。

`removeBlockInternal` 请求 [BlockInfoManager](#blockInfoManager) [移除该数据块的元数据](BlockInfoManager.md#removeBlock)。

最后，`removeBlockInternal` 把存储级别改为 `NONE`，并（向 master）[上报数据块状态](#reportBlockStatus)。

---

如果该数据块既不在 [MemoryStore](#memoryStore) 中，也不在 [DiskStore](#diskStore) 中，`removeBlockInternal` 会记录如下 WARN 日志：

```text
Block [blockId] could not be removed as it was not found on disk or in memory
```

---

以下情况会使用 `removeBlockInternal`：

* 请求 `BlockManager` [存入新数据块](#doPut)以及[移除数据块](#removeBlock)时

## <span id="maybeCacheDiskBytesInMemory"> maybeCacheDiskBytesInMemory { #maybecachediskbytesinmemory }

```scala
maybeCacheDiskBytesInMemory(
  blockInfo: BlockInfo,
  blockId: BlockId,
  level: StorageLevel,
  diskData: BlockData): Option[ChunkedByteBuffer]
```

`maybeCacheDiskBytesInMemory`……FIXME

以下情况会使用 `maybeCacheDiskBytesInMemory`：

* 调用 `BlockManager` 的 [getLocalValues](#getLocalValues) 和 [doGetLocalBytes](#doGetLocalBytes) 时

## 日志 { #logging }

为 `org.apache.spark.storage.BlockManager` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.storage.BlockManager=ALL
```

参见[日志](../spark-logging.md)。

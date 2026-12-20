# 配置属性 { #configuration-properties }

## <span id="spark.app.id"> spark.app.id

Spark 应用程序的唯一标识符，Spark 用它来唯一标识[指标源](metrics/MetricsSystem.md#buildRegistryName)。

默认值：[TaskScheduler.applicationId()](scheduler/TaskScheduler.md#applicationId)

在 [SparkContext](SparkContext.md) 创建时设置

## <span id="spark.broadcast.blockSize"><span id="BROADCAST_BLOCKSIZE"> spark.broadcast.blockSize

数据块中每个分片的大小（除非指定了单位，否则以 kB 为单位）

默认值：`4m`

值太大会降低广播时的并行度（使广播变慢）；但值太小的话，BlockManager 的性能可能会受影响

以下情况会使用：

* 调用 `TorrentBroadcast` 的 [setConf](broadcast-variables/TorrentBroadcast.md#blockSize) 时

## <span id="spark.broadcast.compress"><span id="BROADCAST_COMPRESS"> spark.broadcast.compress

控制是否压缩广播变量（在通过网络发送之前）

默认值：`true`

通常建议开启。压缩会使用 [spark.io.compression.codec](#spark.io.compression.codec)

以下情况会使用：

* 调用 `TorrentBroadcast` 的 [setConf](broadcast-variables/TorrentBroadcast.md#compressionCodec) 时
* [创建](serializer/SerializerManager.md#compressBroadcast) `SerializerManager` 时

## <span id="BUFFER_PAGESIZE"> spark.buffer.pageSize { #spark.buffer.pageSize }

**spark.buffer.pageSize**

每页使用的内存量（以字节为单位）

默认值：（未定义）

以下情况会使用：

* [创建](memory/MemoryManager.md#pageSizeBytes) `MemoryManager` 时

## <span id="spark.cleaner.referenceTracking"><span id="CLEANER_REFERENCE_TRACKING"> spark.cleaner.referenceTracking

控制是否启用 [ContextCleaner](core/ContextCleaner.md)

默认值：`true`

## <span id="spark.diskStore.subDirectories"><span id="DISKSTORE_SUB_DIRECTORIES"> spark.diskStore.subDirectories

[spark.local.dir](#spark.local.dir) 所列各路径下的子目录数量。数据块文件按哈希值分散存放在这些子目录中。

默认值：`64`

由 [BlockManager](storage/BlockManager.md#subDirsPerLocalDir) 和 [DiskBlockManager](storage/DiskBlockManager.md#subDirsPerLocalDir) 使用

## <span id="spark.driver.host"><span id="DRIVER_HOST_ADDRESS"> spark.driver.host

driver（各端点）的地址

默认值：[Utils.localCanonicalHostName](Utils.md#localCanonicalHostName)

## <span id="spark.driver.log.allowErasureCoding"><span id="DRIVER_LOG_ALLOW_EC"> spark.driver.log.allowErasureCoding

默认值：`false`

以下情况会使用：

* 调用 `DfsAsyncWriter` 的 `init` 时

## <span id="spark.driver.log.dfsDir"><span id="DRIVER_LOG_DFS_DIR"> spark.driver.log.dfsDir

兼容 Hadoop DFS 的文件系统上的一个目录，[DriverLogger](DriverLogger.md) 会把 driver 日志复制到这里

默认值：（未定义）

以下情况会使用：

* 调用 `FsHistoryProvider` 的 [startPolling](history-server/FsHistoryProvider.md#startPolling)（以及 [cleanDriverLogs](history-server/FsHistoryProvider.md#cleanDriverLogs)）时
* 调用 `DfsAsyncWriter` 的 `init` 时
* 使用 `DriverLogger` 工具[创建 DriverLogger](DriverLogger.md#apply)（用于 [SparkContext](SparkContext.md#_driverLogger)）时

## <span id="spark.driver.log.persistToDfs.enabled"><span id="DRIVER_LOG_PERSISTTODFS"> spark.driver.log.persistToDfs.enabled

启用 [DriverLogger](DriverLogger.md)

默认值：`false`

以下情况会使用：

* 使用 `DriverLogger` 工具[创建 DriverLogger](DriverLogger.md#apply)（用于 [SparkContext](SparkContext.md#_driverLogger)）时

## <span id="spark.driver.maxResultSize"><span id="MAX_RESULT_SIZE"> spark.driver.maxResultSize

任务结果的大小上限（以字节为单位）

默认值：`1g`

以下情况会使用：

* 请求 `TaskRunner` [运行任务](executor/TaskRunner.md#run)（并[决定序列化任务结果的类型](executor/TaskRunner.md#run-serializedResult)）时

* 请求 `TaskSetManager` [检查任务结果的可用内存](scheduler/TaskSetManager.md#canFetchMoreResults)时

## <span id="spark.driver.port"><span id="DRIVER_PORT"> spark.driver.port

driver（各端点）的端口

默认值：`0`

## <span id="spark.executor.cores"><span id="EXECUTOR_CORES"> spark.executor.cores

[Executor](executor/Executor.md) 的 CPU 核数

默认值：`1`

## <span id="spark.executor.heartbeat.maxFailures"><span id="EXECUTOR_HEARTBEAT_MAX_FAILURES"> spark.executor.heartbeat.maxFailures

[Executor](executor/Executor.md) 向 driver 发送心跳的最大尝试次数，达到该次数后便放弃并退出（退出码为 `56`）。

默认值：`60`

例如，最大失败次数为 `60`（默认值）、[spark.executor.heartbeatInterval](#spark.executor.heartbeatInterval) 为 `10s` 时，`Executor` 最多会尝试发送心跳 `600s`（10 分钟）。

以下情况会使用：

* [创建](executor/Executor.md#HEARTBEAT_MAX_FAILURES) `Executor`（以及执行 [reportHeartBeat](executor/Executor.md#reportHeartBeat)）时

## <span id="spark.executor.heartbeatInterval"><span id="EXECUTOR_HEARTBEAT_INTERVAL"> spark.executor.heartbeatInterval

[Executor](executor/Executor.md#heartbeats-and-active-task-metrics) 心跳（发往 driver）的间隔

默认值：`10s`

以下情况会使用：

* [创建](SparkContext.md#_heartbeater) `SparkContext` 时
* [创建](executor/Executor.md#HEARTBEAT_INTERVAL_MS) `Executor` 以及调用其 [reportHeartBeat](executor/Executor.md#reportHeartBeat) 时
* [创建](HeartbeatReceiver.md#executorHeartbeatIntervalMs) `HeartbeatReceiver` 时

## <span id="spark.executor.id"> spark.executor.id

默认值：（未定义）

## <span id="spark.executor.instances"><span id="EXECUTOR_INSTANCES"> spark.executor.instances

要使用的 [executor](executor/Executor.md) 数量

默认值：（未定义）

## <span id="spark.executor.memory"> spark.executor.memory

[Executor](executor/Executor.md#memory) 使用的内存量

默认值：`1g`

等同于环境变量 [SPARK_EXECUTOR_MEMORY](SparkContext.md#environment-variables)。

## <span id="spark.executor.memoryOverhead"><span id="EXECUTOR_MEMORY_OVERHEAD"> spark.executor.memoryOverhead

为每个 executor 分配的非堆内存量（单位 MiB）

以下情况会使用：

* 从 `ResourceProfile` 获取[默认 executor 资源](stage-level-scheduling/ResourceProfile.md#getDefaultExecutorResources)时
* 创建 `Client`（Spark on YARN）时

## <span id="spark.executor.metrics.fileSystemSchemes"><span id="EXECUTOR_METRICS_FILESYSTEM_SCHEMES"> spark.executor.metrics.fileSystemSchemes

逗号分隔的文件系统 scheme 列表，这些 scheme 会在 [executor 指标](executor/ExecutorSource.md#fileSystemSchemes)中上报

默认值：`file,hdfs`

## <span id="spark.executor.metrics.pollingInterval"><span id="EXECUTOR_METRICS_POLLING_INTERVAL"> spark.executor.metrics.pollingInterval

收集 executor 指标的时间间隔（单位毫秒）：

* `0` - 在 executor 心跳时进行轮询
* 正数 - 按这个间隔进行轮询

默认值：`0`

以下情况会使用：

* [创建](executor/Executor.md#METRICS_POLLING_INTERVAL_MS) `Executor` 时

## <span id="spark.executor.userClassPathFirst"><span id="EXECUTOR_USER_CLASS_PATH_FIRST"> spark.executor.userClassPathFirst

控制是否优先加载用户自定义 jar 包中的类，再加载 Spark jar 包中的类

默认值：`false`

以下情况会使用：

* 请求 `CoarseGrainedExecutorBackend` [创建 ClassLoader](executor/CoarseGrainedExecutorBackend.md#createClassLoader) 时
* [创建](executor/Executor.md#userClassPathFirst) `Executor` 时
* 使用 `Client` 工具（Spark on YARN）执行 `isUserClassPathFirst` 时

## <span id="spark.extraListeners"> spark.extraListeners

逗号分隔的 [SparkListener](SparkListener.md) 全限定类名列表（在 [SparkContext](SparkContext.md) 创建时注册）

默认值：（空）

## <span id="spark.file.transferTo"> spark.file.transferTo

控制是否使用 Java [FileChannel]({{ java.api }}/java/nio/channels/FileChannel.html)（Java NIO）在两个 Java `FileInputStream` 之间复制数据，以提升复制性能

默认值：`true`

以下情况会使用：

* 创建 [BypassMergeSortShuffleWriter](shuffle/BypassMergeSortShuffleWriter.md#transferToEnabled) 和 [UnsafeShuffleWriter](shuffle/UnsafeShuffleWriter.md#transferToEnabled) 时

## <span id="spark.files"> spark.files

[要添加](SparkContext.md#addFile)到 Spark 应用程序中的文件（可以直接作为配置属性定义，也可以通过 `spark-submit` 脚本的 `--files` 选项间接定义）

默认值：（空）

以下情况会使用：

* [创建](SparkContext-creating-instance-internals.md#files) `SparkContext` 时

## <span id="spark.io.encryption.enabled"><span id="IO_ENCRYPTION_ENABLED"> spark.io.encryption.enabled

控制是否对本地磁盘 I/O 加密

默认值：`false`

以下情况会使用：

* 使用 `SparkEnv` 工具[为 driver 创建 SparkEnv](SparkEnv.md#createDriverEnv)（以创建 IO 加密密钥）时
* 请求 `BlockStoreShuffleReader` [读取合并后的记录](shuffle/BlockStoreShuffleReader.md#read)（以及执行 [fetchContinuousBlocksInBatch](shuffle/BlockStoreShuffleReader.md#fetchContinuousBlocksInBatch)）时

## <span id="spark.jars"> spark.jars

默认值：（空）

## <span id="spark.kryo.pool"><span id="KRYO_USE_POOL"> spark.kryo.pool

默认值：`true`

以下情况会使用：

* [创建](serializer/KryoSerializer.md#usePool) `KryoSerializer` 时

## <span id="spark.kryo.unsafe"><span id="KRYO_USE_UNSAFE"> spark.kryo.unsafe

[KryoSerializer](serializer/KryoSerializer.md#useUnsafe) 是否使用基于 Unsafe 的 IO 进行序列化

默认值：`false`

## <span id="spark.local.dir"> spark.local.dir

逗号分隔的目录路径列表，用作“暂存”空间（用于临时存放 map 输出文件、存储在磁盘上的 RDD 等）。建议使用系统中快速本地磁盘（例如 SSD）上的路径。

默认值：`java.io.tmpdir` 系统属性

## <span id="spark.locality.wait"><span id="LOCALITY_WAIT"> spark.locality.wait

在基于本地性的延迟调度中等待 executor 可用的时长（适用于 `PROCESS_LOCAL`、`NODE_LOCAL` 和 `RACK_LOCAL` 这几种 [TaskLocality](scheduler/TaskSchedulerImpl.md#TaskLocality)），除非设置了针对具体本地性级别的配置（即分别对应的 [spark.locality.wait.process](#spark.locality.wait.process)、[spark.locality.wait.node](#spark.locality.wait.node) 和 [spark.locality.wait.rack](#spark.locality.wait.rack)）

默认值：`3s`

## <span id="spark.locality.wait.legacyResetOnTaskLaunch"><span id="LEGACY_LOCALITY_WAIT_RESET"> spark.locality.wait.legacyResetOnTaskLaunch

**（内部）** 是否使用本地性等待的旧行为：每当有任务被调度时就重置延迟计时器。

默认值：`false`

以下情况会使用：

* [创建](scheduler/TaskSchedulerImpl.md#legacyLocalityWaitReset) `TaskSchedulerImpl` 时
* [创建](scheduler/TaskSetManager.md#legacyLocalityWaitReset) `TaskSetManager` 时

## <span id="spark.locality.wait.node"><span id="LOCALITY_WAIT_NODE"> spark.locality.wait.node

[TaskLocality.NODE_LOCAL](scheduler/TaskSchedulerImpl.md#TaskLocality) 的调度延迟

默认值：[spark.locality.wait](#spark.locality.wait)

以下情况会使用：

* 从 `TaskSetManager` 获取 `TaskLocality.NODE_LOCAL` 对应的[本地性等待时长](scheduler/TaskSetManager.md#getLocalityWait)时

## <span id="spark.locality.wait.process"><span id="LOCALITY_WAIT_PROCESS"> spark.locality.wait.process

[TaskLocality.PROCESS_LOCAL](scheduler/TaskSchedulerImpl.md#TaskLocality) 的调度延迟

默认值：[spark.locality.wait](#spark.locality.wait)

以下情况会使用：

* 从 `TaskSetManager` 获取 `TaskLocality.PROCESS_LOCAL` 对应的[本地性等待时长](scheduler/TaskSetManager.md#getLocalityWait)时

## <span id="spark.locality.wait.rack"><span id="LOCALITY_WAIT_RACK"> spark.locality.wait.rack

[TaskLocality.RACK_LOCAL](scheduler/TaskSchedulerImpl.md#TaskLocality) 的调度延迟

默认值：[spark.locality.wait](#spark.locality.wait)

以下情况会使用：

* 从 `TaskSetManager` 获取 `TaskLocality.RACK_LOCAL` 对应的[本地性等待时长](scheduler/TaskSetManager.md#getLocalityWait)时

## <span id="spark.logConf"> spark.logConf

默认值：`false`

## <span id="spark.logLineage"> spark.logLineage

启用后，在执行行动操作（并[运行作业](SparkContext.md#runJob)）时打印 RDD 血缘图（使用 [RDD.toDebugString](rdd/RDD.md#toDebugString)）

默认值：`false`

## <span id="spark.master"> spark.master

Spark 应用程序要连接的集群管理器的 **Master URL**

## <span id="spark.memory.fraction"> spark.memory.fraction

JVM 堆空间中用于执行和存储的比例。

默认值：`0.6`

这个值越低，溢写和缓存数据驱逐就越频繁。这项配置的目的是为内部元数据和用户数据结构预留内存，并为估算稀疏且异常庞大的记录大小时可能出现的误差留出余量。建议保留默认值。

## <span id="spark.memory.offHeap.enabled"><span id="MEMORY_OFFHEAP_ENABLED"> spark.memory.offHeap.enabled

控制 Tungsten 内存是在 JVM 堆上分配（`false`）还是在堆外分配（`true` / 使用 `sun.misc.Unsafe`）。

默认值：`false`

启用后，[spark.memory.offHeap.size](#spark.memory.offHeap.size) 必须[大于 0](memory/MemoryManager.md#tungstenMemoryMode)。

以下情况会使用：

* 从 `MemoryManager` 获取 [tungstenMemoryMode](memory/MemoryManager.md#tungstenMemoryMode) 时

## <span id="spark.memory.offHeap.size"><span id="MEMORY_OFFHEAP_SIZE"> spark.memory.offHeap.size

可分配的堆外内存上限（以字节为单位）

默认值：`0`

这项设置不影响堆内存的使用，所以如果 executor 的总内存消耗必须控制在某个硬性上限之内，请相应地调小 JVM 堆大小。

不能为负数；启用 [spark.memory.offHeap.enabled](#spark.memory.offHeap.enabled) 时必须设为正数

## <span id="spark.memory.storageFraction"><span id="MEMORY_STORAGE_FRACTION"> spark.memory.storageFraction

不会被驱逐的存储内存占 [spark.memory.fraction](#spark.memory.fraction) 所预留内存区域的比例。

默认值：`0.5`

这个值越高，可供执行使用的工作内存就可能越少，任务也可能更频繁地溢写到磁盘。建议使用默认值。

必须在 `[0,1)` 范围内

以下情况会使用：

* [创建](memory/UnifiedMemoryManager.md#apply) `UnifiedMemoryManager` 时
* [创建](memory/MemoryManager.md#offHeapStorageMemory) `MemoryManager` 时

## <span id="spark.network.io.preferDirectBufs"> spark.network.io.preferDirectBufs

默认值：`true`

## <span id="spark.network.maxRemoteBlockSizeFetchToMem"><span id="MAX_REMOTE_BLOCK_SIZE_FETCH_TO_MEM"> spark.network.maxRemoteBlockSizeFetchToMem

远程数据块的大小超过这个阈值（以字节为单位）时，会被拉取到磁盘上

这是为了避免单个巨大的请求占用过多内存。注意，这项配置同时影响 shuffle 拉取和 block manager 的远程数据块拉取。

使用外部 shuffle 服务时，版本至少为 2.3.0

默认值：`200m`

以下情况会使用：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的记录](shuffle/BlockStoreShuffleReader.md#read)时
* 调用 `NettyBlockTransferService` 的 [uploadBlock](storage/NettyBlockTransferService.md#uploadBlock) 时
* 调用 `BlockManager` 的 [fetchRemoteManagedBuffer](storage/BlockManager.md#fetchRemoteManagedBuffer) 时

## <span id="spark.network.sharedByteBufAllocators.enabled"> spark.network.sharedByteBufAllocators.enabled

默认值：`true`

## <span id="spark.network.timeout"><span id="NETWORK_TIMEOUT"> spark.network.timeout

RPC 远程端点查找使用的网络超时时间（单位秒）

默认值：`120s`

## <span id="spark.network.timeoutInterval"><span id="NETWORK_TIMEOUT_INTERVAL"> spark.network.timeoutInterval

（单位毫秒）

默认值：[spark.storage.blockManagerTimeoutIntervalMs](#STORAGE_BLOCKMANAGER_TIMEOUTINTERVAL)

## <span id="spark.rdd.compress"> spark.rdd.compress

控制以序列化形式存储 RDD 分区时是否压缩

默认值：`false`

## <span id="spark.reducer.maxBlocksInFlightPerAddress"><span id="REDUCER_MAX_BLOCKS_IN_FLIGHT_PER_ADDRESS"> spark.reducer.maxBlocksInFlightPerAddress

每个 reduce 任务从同一主机端口同时拉取的远程数据块数量上限

如果在一次拉取中或同时从某个地址请求大量数据块，可能会导致提供服务的 executor 或 Node Manager 崩溃。启用外部 shuffle 时，这项配置对于降低 Node Manager 的负载尤其有用。可以把它设为较低的值来缓解这个问题。

默认值：（不限）

以下情况会使用：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的记录](shuffle/BlockStoreShuffleReader.md#read)时

## <span id="spark.reducer.maxReqsInFlight"><span id="REDUCER_MAX_REQS_IN_FLIGHT"> spark.reducer.maxReqsInFlight

任一时刻用于拉取数据块的远程请求的最大数量

集群中的主机数量增加时，可能会导致一个或多个节点收到非常多的入站连接，导致 worker 因负载过重而出故障。限制拉取请求的数量可以缓解这种情况

默认值：（不限）

以下情况会使用：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的记录](shuffle/BlockStoreShuffleReader.md#read)时

## <span id="spark.reducer.maxSizeInFlight"><span id="REDUCER_MAX_SIZE_IN_FLIGHT"> spark.reducer.maxSizeInFlight

每个 reduce 任务同时拉取的 map 输出的总大小上限（除非另行指定，否则单位为 MiB）

由于每份输出都需要创建一个缓冲区来接收，这相当于每个 reduce 任务的固定内存开销，所以除非内存很充裕，否则请保持较小的值

默认值：`48m`

以下情况会使用：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的记录](shuffle/BlockStoreShuffleReader.md#read)时

## <span id="spark.repl.class.uri"> spark.repl.class.uri

控制以序列化形式存储 RDD 分区时是否压缩

默认值：`false`

## <span id="spark.rpc.lookupTimeout"> spark.rpc.lookupTimeout

[默认的端点查找超时时间](rpc/RpcEnv.md#defaultLookupTimeout)

默认值：`120s`

## <span id="spark.rpc.message.maxSize"><span id="RPC_MESSAGE_MAX_SIZE"> spark.rpc.message.maxSize

RPC 通信允许的最大消息大小（除非指定，否则单位为 `MB`）

默认值：`128`

必须小于 [2047MB](rpc/RpcUtils.md#MAX_MESSAGE_SIZE_IN_MB)（`Int.MaxValue / 1024 / 1024`）

以下情况会使用：

* 请求 `CoarseGrainedSchedulerBackend` [启动任务](scheduler/CoarseGrainedSchedulerBackend.md#launchTasks)时
* 从 `RpcUtils` 获取[最大消息大小](rpc/RpcUtils.md#maxMessageSizeBytes)时
    * [创建](executor/Executor.md#maxDirectResultSize) `Executor` 时
    * [创建](scheduler/MapOutputTrackerMaster.md#maxRpcMessageSize) `MapOutputTrackerMaster` 时（并确保 [spark.shuffle.mapOutput.minSizeForBroadcast](#spark.shuffle.mapOutput.minSizeForBroadcast) 低于这个阈值）

## spark.scheduler

### barrier.maxConcurrentTasksCheck.interval { #spark.scheduler.barrier.maxConcurrentTasksCheck.interval }

**spark.scheduler.barrier.maxConcurrentTasksCheck.interval**

### barrier.maxConcurrentTasksCheck.maxFailures { #spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures }

**spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures**

### minRegisteredResourcesRatio { #spark.scheduler.minRegisteredResourcesRatio }

**spark.scheduler.minRegisteredResourcesRatio**

提交任务之前（已注册资源 / 预期总资源）的最小比例

默认值：（未定义）

### <span id="SCHEDULER_REVIVE_INTERVAL"> spark.scheduler.revive.interval { #spark.scheduler.revive.interval }

**spark.scheduler.revive.interval**

两次重新发起资源 offer（revive）之间的时间间隔（单位毫秒）

默认值：`1s`

以下情况会使用：

* 调用 `DriverEndpoint` 的 [onStart](scheduler/DriverEndpoint.md#onStart) 时

## <span id="spark.serializer"> spark.serializer

（[driver 和 executor](SparkEnv.md#create) 所用）[Serializer](serializer/Serializer.md) 的全限定类名

默认值：`org.apache.spark.serializer.JavaSerializer`

以下情况会使用：

* 使用 `SparkEnv` 工具[创建 SparkEnv](SparkEnv.md#create) 时
* 调用 `SparkConf` 的 [registerKryoClasses](SparkConf.md#registerKryoClasses) 时（作为副作用）

## spark.shuffle

### sort.io.plugin.class { #spark.shuffle.sort.io.plugin.class }

**spark.shuffle.sort.io.plugin.class**

用于 [shuffle IO](shuffle/ShuffleDataIO.md) 的类名

默认值：[LocalDiskShuffleDataIO](shuffle/LocalDiskShuffleDataIO.md)

以下情况会使用：

* 调用 `ShuffleDataIOUtils` 的 [loadShuffleDataIO](shuffle/ShuffleDataIOUtils.md#loadShuffleDataIO) 时

### <span id="SHUFFLE_CHECKSUM_ENABLED"> checksum.enabled { #spark.shuffle.checksum.enabled }

**spark.shuffle.checksum.enabled**

控制是否对 shuffle 数据计算校验和。
启用后，Spark 会为 map 输出文件中每个分区的数据计算校验和，并把这些值存放在磁盘上的校验和文件中。
检测到 shuffle 数据损坏时，Spark 会借助校验和文件尝试诊断损坏的原因（例如网络问题、磁盘问题等）。

默认值：`true`

### compress { #spark.shuffle.compress }

**spark.shuffle.compress**

启用后，shuffle 输出在存储时会被压缩

默认值：`true`

### <span id="SHUFFLE_DETECT_CORRUPT"> detectCorrupt { #spark.shuffle.detectCorrupt }

**spark.shuffle.detectCorrupt**

控制是否检查已拉取的数据块有无损坏

默认值：`true`

以下情况会使用：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的记录](shuffle/BlockStoreShuffleReader.md#read)时

### <span id="SHUFFLE_DETECT_CORRUPT_MEMORY"> detectCorrupt.useExtraMemory { #spark.shuffle.detectCorrupt.useExtraMemory }

**spark.shuffle.detectCorrupt.useExtraMemory**

启用后，会借助额外的内存对压缩/加密流的一部分进行解压/解密，以便尽早发现损坏。抛出的任何 `IOException` 都会使任务重试一次；如果再次因同样的异常失败，就会抛出 `FetchFailedException`，以重试上一个阶段

默认值：`false`

以下情况会使用：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的记录](shuffle/BlockStoreShuffleReader.md#read)时

### file.buffer { #spark.shuffle.file.buffer }

**spark.shuffle.file.buffer**

每个 shuffle 文件输出流的内存缓冲区大小，除非另行指定，否则单位为 KiB。这些缓冲区可以减少创建 shuffle 中间文件时的磁盘寻道次数和系统调用次数。

默认值：`32k`

必须大于 `0`，且小于等于 `2097151`（`(Integer.MAX_VALUE - 15) / 1024`）

创建以下对象时会使用：

* [BypassMergeSortShuffleWriter](shuffle/BypassMergeSortShuffleWriter.md)
* [ShuffleExternalSorter](shuffle/ShuffleExternalSorter.md)
* [UnsafeShuffleWriter](shuffle/UnsafeShuffleWriter.md)
* [ExternalAppendOnlyMap](shuffle/ExternalAppendOnlyMap.md)
* [ExternalSorter](shuffle/ExternalSorter.md)

### manager { #spark.shuffle.manager }

**spark.shuffle.manager**

Spark 应用程序中 [ShuffleManager](shuffle/ShuffleManager.md) 的全限定类名或别名

默认值：`sort`

支持的别名：

* `sort`
* `tungsten-sort`

请求 `SparkEnv` 对象[为 driver 或 executor 创建“基础” SparkEnv](SparkEnv.md#create) 时会使用

### <span id="SHUFFLE_MAP_OUTPUT_PARALLEL_AGGREGATION_THRESHOLD"> mapOutput.parallelAggregationThreshold { #spark.shuffle.mapOutput.parallelAggregationThreshold }

**spark.shuffle.mapOutput.parallelAggregationThreshold**

**（内部）** 当 mapper 数 * shuffle 分区数大于或等于这个阈值时，会使用多线程。注意，实际的并行度按 mapper 数 * shuffle 分区数 / 这个阈值 + 1 计算，所以这个阈值应该为正数。

默认值：`10000000`

以下情况会使用：

* 从 `MapOutputTrackerMaster` 获取 [ShuffleDependency 的统计信息](scheduler/MapOutputTrackerMaster.md#getStatistics)时

### <span id="SHUFFLE_MIN_NUM_PARTS_TO_HIGHLY_COMPRESS"> minNumPartitionsToHighlyCompress { #spark.shuffle.minNumPartitionsToHighlyCompress }

**spark.shuffle.minNumPartitionsToHighlyCompress**

**（内部）** `MapStatus` 工具优先选用 [HighlyCompressedMapStatus](scheduler/MapStatus.md#HighlyCompressedMapStatus)（而不是 [CompressedMapStatus](scheduler/MapStatus.md#CompressedMapStatus)）的最小分区数（阈值）（用于 [ShuffleWriter](shuffle/ShuffleWriter.md)）。

默认值：`2000`

必须是正整数（大于 `0`）

### <span id="PUSH_BASED_SHUFFLE_ENABLED"> push.enabled { #spark.shuffle.push.enabled }

**spark.shuffle.push.enabled**

在客户端启用[基于推送的 Shuffle](./push-based-shuffle.md)

默认值：`false`

需要与服务端标志 `spark.shuffle.push.server.mergedShuffleFileManagerImpl` 配合使用：必须把后者设置为合适的 `org.apache.spark.network.shuffle.MergedShuffleFileManager` 实现，才能启用基于推送的 shuffle

以下情况会使用：

* 使用 `Utils` 工具[判断是否启用了基于推送的 shuffle](Utils.md#isPushBasedShuffleEnabled)时

### <span id="SHUFFLE_HOST_LOCAL_DISK_READING_ENABLED"> readHostLocalDisk { #spark.shuffle.readHostLocalDisk }

**spark.shuffle.readHostLocalDisk**

启用后（同时关闭 [spark.shuffle.useOldFetchProtocol](#spark.shuffle.useOldFetchProtocol)、启用 [spark.shuffle.service.enabled](external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled)），向运行在同一主机上的 block manager 请求的 shuffle 数据块会直接从磁盘读取，而不是作为远程数据块通过网络拉取。

默认值：`true`

### <span id="SHUFFLE_REGISTRATION_MAX_ATTEMPTS"> registration.maxAttempts { #spark.shuffle.registration.maxAttempts }

**spark.shuffle.registration.maxAttempts**

[向外部 Shuffle 服务注册 BlockManager](storage/BlockManager.md#registerWithExternalShuffleServer) 的尝试次数

默认值：`3`

请求 `BlockManager` [向外部 Shuffle 服务器注册](storage/BlockManager.md#registerWithExternalShuffleServer)时会使用

### <span id="SHUFFLE_SORT_BYPASS_MERGE_THRESHOLD"> sort.bypassMergeThreshold { #spark.shuffle.sort.bypassMergeThreshold }

**spark.shuffle.sort.bypassMergeThreshold**

reduce 分区数的上限：低于这个值且没有 map 端聚合时，[SortShuffleManager](shuffle/SortShuffleManager.md) 会避免对数据做归并排序

默认值：`200`

以下情况会使用：

* 使用 `SortShuffleWriter` 工具执行 [shouldBypassMergeSort](shuffle/SortShuffleWriter.md#shouldBypassMergeSort) 时
* 调用 `ShuffleExchangeExec`（[Spark SQL]({{ book.spark_sql }}/physical-operators/ShuffleExchangeExec)）物理算子的 `prepareShuffleDependency` 时

### spill.initialMemoryThreshold { #spark.shuffle.spill.initialMemoryThreshold }

**spark.shuffle.spill.initialMemoryThreshold**

内存中集合大小的初始阈值

默认值：5MB

由 [Spillable](shuffle/Spillable.md#initialMemoryThreshold) 使用

### <span id="SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD"> spill.numElementsForceSpillThreshold { #spark.shuffle.spill.numElementsForceSpillThreshold }

**spark.shuffle.spill.numElementsForceSpillThreshold**

**（内部）** 强制 shuffle 排序器溢写之前，内存中元素的最大数量。

默认值：`Integer.MAX_VALUE`

默认值意味着不会主动强制排序器溢写，只有当 Spark 触及某些限制时才会溢写，例如排序器中指针数组的最大页大小限制。

以下情况会使用：

* 创建 [ShuffleExternalSorter](shuffle/ShuffleExternalSorter.md) 时
* 创建 [Spillable](shuffle/Spillable.md) 时
* 从 Spark SQL 的 `SortBasedAggregator` 获取 `UnsafeKVExternalSorter` 时
* 调用 Spark SQL 的 `ObjectAggregationMap` 的 `dumpToExternalSorter` 时
* 创建 Spark SQL 的 `UnsafeExternalRowSorter` 时
* 从 Spark SQL 的 `UnsafeFixedWidthAggregationMap` 获取 `UnsafeKVExternalSorter` 时

### <span id="SHUFFLE_SYNC"> sync { #spark.shuffle.sync }

**spark.shuffle.sync**

控制 `DiskBlockObjectWriter` 在[提交单个原子数据块](storage/DiskBlockObjectWriter.md#commitAndGet)时，是否强制把未完成的写入刷到磁盘（即所有操作系统缓冲区都要与磁盘同步，以确保对文件的所有更改确实记录到了存储中）

默认值：`false`

从 `BlockManager` 获取 [DiskBlockObjectWriter](storage/BlockManager.md#getDiskWriter) 时会使用

### <span id="SHUFFLE_USE_OLD_FETCH_PROTOCOL"> useOldFetchProtocol { #spark.shuffle.useOldFetchProtocol }

**spark.shuffle.useOldFetchProtocol**

拉取 shuffle 数据块时是否使用旧协议。只有当新版 Spark 的作业需要从旧版外部 shuffle 服务拉取 shuffle 数据块时，才为兼容而启用。

默认值：`false`

## <span id="spark.speculation"> spark.speculation

控制[任务推测执行](speculative-execution-of-tasks.md)

默认值：`false`

## <span id="spark.speculation.interval"> spark.speculation.interval

[任务推测执行](speculative-execution-of-tasks.md)中，检查推测任务之前使用的时间间隔。

默认值：`100ms`

## <span id="spark.speculation.multiplier"> spark.speculation.multiplier

默认值：`1.5`

## <span id="spark.speculation.quantile"> spark.speculation.quantile

[任务推测执行](speculative-execution-of-tasks.md)中，尚未完成的任务占多少比例时开始推测。

默认值：`0.75`

## <span id="spark.storage.blockManagerSlaveTimeoutMs"><span id="STORAGE_BLOCKMANAGER_SLAVE_TIMEOUT"> spark.storage.blockManagerSlaveTimeoutMs

（单位毫秒）

默认值：[spark.network.timeout](#NETWORK_TIMEOUT)

## <span id="spark.storage.blockManagerTimeoutIntervalMs"><span id="STORAGE_BLOCKMANAGER_TIMEOUTINTERVAL"> spark.storage.blockManagerTimeoutIntervalMs

（单位毫秒）

默认值：`60s`

## <span id="spark.storage.localDiskByExecutors.cacheSize"><span id="STORAGE_LOCAL_DISK_BY_EXECUTORS_CACHE_SIZE"> spark.storage.localDiskByExecutors.cacheSize

最多缓存多少个 executor 的本地目录信息。这个大小同时适用于 driver 端和 executor 端，以免存储无限增长。从同一主机拉取持久化到磁盘的 RDD 数据块或 shuffle 数据块时（设置了 [spark.shuffle.readHostLocalDisk](#spark.shuffle.readHostLocalDisk) 时），会使用这个缓存来避免走网络。

默认值：`1000`

## <span id="spark.storage.replication.policy"> spark.storage.replication.policy

默认值：[RandomBlockReplicationPolicy](storage/RandomBlockReplicationPolicy.md)

## <span id="spark.storage.unrollMemoryThreshold"><span id="STORAGE_UNROLL_MEMORY_THRESHOLD"> spark.storage.unrollMemoryThreshold

展开（物化）数据块以存入内存时的初始内存阈值（以字节为单位）

默认值：`1024 * 1024`

最多不能超过[可用于存储的内存总量](storage/MemoryStore.md#maxMemory)

以下情况会使用：

* [创建](storage/MemoryStore.md#unrollMemoryThreshold) `MemoryStore` 时

## <span id="spark.submit.deployMode"><span id="DEPLOY_MODE"> spark.submit.deployMode

* `client`（默认）
* `cluster`

## <span id="spark.task.cpus"><span id="CPUS_PER_TASK"> spark.task.cpus

调度（_分配_）给一个任务的 CPU 核数

默认值：`1`

以下情况会使用：

* [创建](dynamic-allocation/ExecutorAllocationManager.md#tasksPerExecutorForFullParallelism) `ExecutorAllocationManager` 时
* [创建](scheduler/TaskSchedulerImpl.md#CPUS_PER_TASK) `TaskSchedulerImpl` 时
* 请求 `AppStatusListener` [处理 SparkListenerEnvironmentUpdate 事件](status/AppStatusListener.md#onEnvironmentUpdate)时
* 使用 `SparkContext` 工具[创建 TaskScheduler](SparkContext.md#createTaskScheduler) 时
* 调用 `ResourceProfile` 的 [getDefaultTaskResources](stage-level-scheduling/ResourceProfile.md#getDefaultTaskResources) 时
* 调用 `LocalityPreferredContainerPlacementStrategy` 的 `numExecutorsPending` 时

## <span id="spark.task.maxDirectResultSize"><span id="TASK_MAX_DIRECT_RESULT_SIZE"> spark.task.maxDirectResultSize

以 [DirectTaskResult](scheduler/TaskResult.md#DirectTaskResult) 形式发送给 driver 的任务结果的大小上限（以字节为单位）

默认值：`1048576B`（`1L << 20`）

以下情况会使用：

* 请求 `TaskRunner` [运行任务](executor/TaskRunner.md#run)（并[决定序列化任务结果的类型](executor/TaskRunner.md#run-serializedResult)）时

## <span id="spark.task.maxFailures"><span id="TASK_MAX_FAILURES"> spark.task.maxFailures

（某个 [TaskSet](scheduler/TaskSet.md) 中）单个任务的失败次数达到多少时，放弃整个 `TaskSet`，进而放弃作业

默认值：`4`

## <span id="spark.plugins"> spark.plugins

逗号分隔的类名列表，这些类实现了 [org.apache.spark.api.plugin.SparkPlugin](plugins/SparkPlugin.md)，会被加载到 Spark 应用程序中。

默认值：`(empty)`

起始版本：`3.0.0`

在 [SparkContext](SparkContext.md) 创建时设置

## <span id="spark.plugins.defaultList"> spark.plugins.defaultList

FIXME

## <span id="spark.ui.showConsoleProgress"><span id="UI_SHOW_CONSOLE_PROGRESS"> spark.ui.showConsoleProgress

控制是否启用 [ConsoleProgressBar](ConsoleProgressBar.md)，在控制台中显示进度条

默认值：`false`

<!---
## Review Me

## Properties { #properties }

<table markdown="1">
<tr markdown="1">
<th markdown="span">Name</th>
<th markdown="span">Description</th>
</tr>
<tr markdown="1">
<td markdown="block">

spark.blockManager.port
a

</td>
<td markdown="block">

<span id="spark.blockManager.port"></span><span id="BLOCK_MANAGER_PORT"></span> Port to use for block managers to listen on when a more specific setting is not provided (i.e. spark.driver.blockManager.port for the driver).

Default: `0`

In Spark on Kubernetes the default port is `7079`

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.default.parallelism
a

</td>
<td markdown="block">

<span id="spark.default.parallelism"></span> Number of partitions to use for [HashPartitioner](rdd/HashPartitioner.md)

`spark.default.parallelism` corresponds to [default parallelism](scheduler/SchedulerBackend.md#defaultParallelism) of a scheduler backend and is as follows:

* The number of threads for [LocalSchedulerBackend](local/LocalSchedulerBackend.md).
* the number of CPU cores in Spark on Mesos and defaults to `8`.
* Maximum of `totalCoreCount` and `2` in [CoarseGrainedSchedulerBackend](scheduler/CoarseGrainedSchedulerBackend.md#defaultParallelism).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.driver.blockManager.port
a

</td>
<td markdown="block">

<span id="spark.driver.blockManager.port"></span><span id="DRIVER_BLOCK_MANAGER_PORT"></span> Port the [block manager](storage/BlockManager.md) on the driver listens on

Default: spark.blockManager.port

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.executor.extraClassPath
a

</td>
<td markdown="block">

<span id="spark.executor.extraClassPath"></span><span id="EXECUTOR_CLASS_PATH"></span> *User-defined class path for executors*, i.e. URLs representing user-defined class path entries that are added to an executor's class path. URLs are separated by system-dependent path separator, i.e. `:` on Unix-like systems and `;` on Microsoft Windows.

Default: `(empty)`

Used when:

* `StandaloneSchedulerBackend` (Spark Standalone) is requested to `start` (and creates a command for [CoarseGrainedExecutorBackend](executor/CoarseGrainedExecutorBackend.md))

* Spark local's `LocalSchedulerBackend` is requested for the [user-defined class path for executors](local/LocalSchedulerBackend.md)

* Spark on Mesos' `MesosCoarseGrainedSchedulerBackend` is requested to create a command for CoarseGrainedExecutorBackend

* Spark on Mesos' `MesosFineGrainedSchedulerBackend` is requested to create a command for `MesosExecutorBackend`

* Spark on Kubernetes' `BasicExecutorFeatureStep` is requested to `configurePod`

* Spark on YARN's `ExecutorRunnable` is requested to prepareEnvironment (for `CoarseGrainedExecutorBackend`)

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.executor.extraJavaOptions
a

</td>
<td markdown="block">

<span id="spark.executor.extraJavaOptions"></span> Extra Java options of an [Executor](executor/Executor.md)

Used when Spark on YARN's `ExecutorRunnable` is requested to prepare the command to launch CoarseGrainedExecutorBackend in a YARN container

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.executor.extraLibraryPath
a

</td>
<td markdown="block">

<span id="spark.executor.extraLibraryPath"></span> Extra library paths separated by system-dependent path separator, i.e. `:` on Unix/MacOS systems and `;` on Microsoft Windows

Used when Spark on YARN's `ExecutorRunnable` is requested to prepare the command to launch CoarseGrainedExecutorBackend in a YARN container

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.executor.uri
a

</td>
<td markdown="block">

<span id="spark.executor.uri"></span> Equivalent to `SPARK_EXECUTOR_URI`

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.executor.logs.rolling.time.interval
a

</td>
<td markdown="block">

<span id="spark.executor.logs.rolling.time.interval"></span>

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.executor.logs.rolling.strategy
a

</td>
<td markdown="block">

<span id="spark.executor.logs.rolling.strategy"></span>

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.executor.logs.rolling.maxRetainedFiles
a

</td>
<td markdown="block">

<span id="spark.executor.logs.rolling.maxRetainedFiles"></span>

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.executor.logs.rolling.maxSize
a

</td>
<td markdown="block">

<span id="spark.executor.logs.rolling.maxSize"></span>

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.executor.port
a

</td>
<td markdown="block">

<span id="spark.executor.port"></span>

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.launcher.port
a

</td>
<td markdown="block">

<span id="spark.launcher.port"></span>

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.launcher.secret
a

</td>
<td markdown="block">

<span id="spark.launcher.secret"></span>

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.logging.exceptionPrintInterval
a

</td>
<td markdown="block">

<span id="spark.logging.exceptionPrintInterval"></span> How frequently to reprint duplicate exceptions in full (in millis).

Default: `10000`

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.scheduler.allocation.file
a

</td>
<td markdown="block">

<span id="spark.scheduler.allocation.file"></span> Path to the configuration file of [FairSchedulableBuilder](scheduler/FairSchedulableBuilder.md)

Default: `fairscheduler.xml` (on a Spark application's class path)

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.scheduler.executorTaskBlacklistTime
a

</td>
<td markdown="block">

<span id="spark.scheduler.executorTaskBlacklistTime"></span> How long to wait before a task can be re-launched on the executor where it once failed. It is to prevent repeated task failures due to executor failures.

Default: `0L`

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.scheduler.mode
a

</td>
<td markdown="block">

<span id="spark.scheduler.mode"></span><span id="SCHEDULER_MODE_PROPERTY"></span> *Scheduling Mode* of the [TaskSchedulerImpl](scheduler/TaskSchedulerImpl.md), i.e. case-insensitive name of the [scheduling mode](scheduler/SchedulingMode.md) that `TaskSchedulerImpl` uses to choose between the [available SchedulableBuilders](scheduler/SchedulableBuilder.md#implementations) for task scheduling (of tasks of jobs submitted for execution to the same `SparkContext`)

Default: `FIFO`

Supported values:

* *FAIR* for fair sharing (of cluster resources)
* *FIFO* (default) for queueing jobs one after another

*Task scheduling* is an algorithm that is used to assign cluster resources (CPU cores and memory) to tasks (that are part of jobs with one or more stages). Fair sharing allows for executing tasks of different jobs at the same time (that were all submitted to the same `SparkContext`). In FIFO scheduling mode a single `SparkContext` can submit a single job for execution only (regardless of how many cluster resources the job really use which could lead to a inefficient utilization of cluster resources and a longer execution of the Spark application overall).

Scheduling mode is particularly useful in multi-tenant environments in which a single `SparkContext` could be shared across different users (to make a cluster resource utilization more efficient).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.starvation.timeout
a

</td>
<td markdown="block">

<span id="spark.starvation.timeout"></span> Threshold above which Spark warns a user that an initial TaskSet may be starved

Default: `15s`

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.storage.exceptionOnPinLeak
a

</td>
<td markdown="block">

<span id="spark.storage.exceptionOnPinLeak"></span>

</td>
</tr>
<tr markdown="1">
<td markdown="block">

spark.unsafe.exceptionOnMemoryLeak
a

</td>
<td markdown="block">

<span id="spark.unsafe.exceptionOnMemoryLeak"></span>

</td>
</tr>
</table>

## spark.shuffle.spill.batchSize { #spark.shuffle.spill.batchSize }

Size of object batches when reading or writing from serializers.

Default: `10000`

Used by [ExternalAppendOnlyMap](shuffle/ExternalAppendOnlyMap.md) and [ExternalSorter](shuffle/ExternalSorter.md)

## spark.shuffle.mapOutput.dispatcher.numThreads { #spark.shuffle.mapOutput.dispatcher.numThreads }

Default: `8`

## spark.shuffle.mapOutput.minSizeForBroadcast { #spark.shuffle.mapOutput.minSizeForBroadcast }

Size of serialized shuffle map output statuses when [MapOutputTrackerMaster](scheduler/MapOutputTrackerMaster.md#MessageLoop) uses to determine whether to use a broadcast variable to send them to executors

Default: `512k`

Must be below [spark.rpc.message.maxSize](#spark.rpc.message.maxSize) (to prevent sending an RPC message that is too large)

## spark.shuffle.reduceLocality.enabled { #spark.shuffle.reduceLocality.enabled }

Enables locality preferences for reduce tasks

Default: `true`

When enabled (`true`), MapOutputTrackerMaster will [compute the preferred hosts](scheduler/MapOutputTrackerMaster.md#getPreferredLocationsForShuffle) on which to run a given map output partition in a given shuffle, i.e. the nodes that the most outputs for that partition are on.

## spark.shuffle.sort.initialBufferSize { #spark.shuffle.sort.initialBufferSize }

Initial buffer size for sorting

Default: [4096](shuffle/UnsafeShuffleWriter.md#DEFAULT_INITIAL_SORT_BUFFER_SIZE)

Used exclusively when `UnsafeShuffleWriter` is requested to [open](shuffle/UnsafeShuffleWriter.md#open) (and creates a [ShuffleExternalSorter](shuffle/ShuffleExternalSorter.md))

## spark.shuffle.unsafe.file.output.buffer { #spark.shuffle.unsafe.file.output.buffer }

The file system for this buffer size after each partition is written in unsafe shuffle writer. In KiB unless otherwise specified.

Default: `32k`

Must be greater than `0` and less than or equal to `2097151` (`(Integer.MAX_VALUE - 15) / 1024`)

## spark.scheduler.maxRegisteredResourcesWaitingTime { #spark.scheduler.maxRegisteredResourcesWaitingTime }

Time to wait for sufficient resources available

Default: `30s`

## spark.shuffle.unsafe.fastMergeEnabled { #spark.shuffle.unsafe.fastMergeEnabled }

Enables fast merge strategy for UnsafeShuffleWriter to [merge spill files](shuffle/UnsafeShuffleWriter.md#mergeSpills).

Default: `true`

## spark.shuffle.spill.compress { #spark.shuffle.spill.compress }

Controls whether to compress shuffle output temporarily spilled to disk.

Default: `true`

## spark.block.failures.beforeLocationRefresh { #spark.block.failures.beforeLocationRefresh }

Default: `5`

## spark.closure.serializer { #spark.closure.serializer }

[Serializer](serializer/Serializer.md)

Default: `org.apache.spark.serializer.JavaSerializer`

## spark.buffer.size { #spark.buffer.size }

Default: `65536`

## spark.cleaner.referenceTracking.cleanCheckpoints { #spark.cleaner.referenceTracking.cleanCheckpoints }

Enables cleaning checkpoint files when a checkpointed reference is out of scope

Default: `false`

## spark.cleaner.periodicGC.interval { #spark.cleaner.periodicGC.interval }

Controls how often to trigger a garbage collection

Default: `30min`

## spark.cleaner.referenceTracking.blocking { #spark.cleaner.referenceTracking.blocking }

Controls whether the cleaning thread should block on cleanup tasks (other than shuffle, which is controlled by spark.cleaner.referenceTracking.blocking.shuffle)

Default: `true`

## spark.cleaner.referenceTracking.blocking.shuffle { #spark.cleaner.referenceTracking.blocking.shuffle }

Controls whether the cleaning thread should block on shuffle cleanup tasks.

Default: `false`

## spark.app.name { #spark.app.name }

Application Name

Default: (undefined)

## spark.rpc.numRetries { #spark.rpc.numRetries }

Number of attempts to send a message to and receive a response from a remote endpoint.

Default: `3`

## spark.rpc.retry.wait { #spark.rpc.retry.wait }

Time to wait between retries.

Default: `3s`

## spark.rpc.askTimeout { #spark.rpc.askTimeout }

Timeout for RPC ask calls

Default: `120s`
-->

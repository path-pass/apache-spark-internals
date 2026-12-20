---
title: Utils
---

# Utils 工具 { #utils-utility }

## <span id="getDynamicAllocationInitialExecutors"> getDynamicAllocationInitialExecutors { #getdynamicallocationinitialexecutors }

```scala
getDynamicAllocationInitialExecutors(
  conf: SparkConf): Int
```

`getDynamicAllocationInitialExecutors` 取以下配置属性中的最大值，作为 executor 的初始数量：

* [spark.dynamicAllocation.initialExecutors](dynamic-allocation/configuration-properties.md#spark.dynamicAllocation.initialExecutors)
* [spark.dynamicAllocation.minExecutors](dynamic-allocation/configuration-properties.md#spark.dynamicAllocation.minExecutors)
* [spark.executor.instances](configuration-properties.md#spark.executor.instances)

`getDynamicAllocationInitialExecutors` 会记录如下 INFO 日志：

```text
Using initial executors = [initialExecutors],
max of spark.dynamicAllocation.initialExecutors, spark.dynamicAllocation.minExecutors and spark.executor.instances
```

---

如果 [spark.dynamicAllocation.initialExecutors](dynamic-allocation/configuration-properties.md#spark.dynamicAllocation.initialExecutors) 小于 [spark.dynamicAllocation.minExecutors](dynamic-allocation/configuration-properties.md#spark.dynamicAllocation.minExecutors)，`getDynamicAllocationInitialExecutors` 会记录如下 WARN 日志：

```text
spark.dynamicAllocation.initialExecutors less than spark.dynamicAllocation.minExecutors is invalid,
ignoring its setting, please update your configs.
```

如果 [spark.executor.instances](configuration-properties.md#spark.executor.instances) 小于 [spark.dynamicAllocation.minExecutors](dynamic-allocation/configuration-properties.md#spark.dynamicAllocation.minExecutors)，`getDynamicAllocationInitialExecutors` 会记录如下 WARN 日志：

```text
spark.executor.instances less than spark.dynamicAllocation.minExecutors is invalid,
ignoring its setting, please update your configs.
```

以下情况会使用 `getDynamicAllocationInitialExecutors`：

* [创建](dynamic-allocation/ExecutorAllocationManager.md#initialNumExecutors) `ExecutorAllocationManager` 时
* 使用 `SchedulerBackendUtils` 工具执行 [getInitialTargetExecutorNumber](scheduler/SchedulerBackendUtils.md#getInitialTargetExecutorNumber) 时

## <span id="getConfiguredLocalDirs"> 临时工作空间的本地目录 { #local-directories-for-scratch-space }

```scala
getConfiguredLocalDirs(
  conf: SparkConf): Array[String]
```

`getConfiguredLocalDirs` 返回 Spark 可以写入文件的本地目录。

---

`getConfiguredLocalDirs` 根据给定 [SparkConf](SparkConf.md) 中的配置属性 [spark.shuffle.service.enabled](external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled)，判断是否启用了[外部 Shuffle 服务](external-shuffle-service/ExternalShuffleService.md)。

在 YARN 容器中（存在 `CONTAINER_ID`）时，`getConfiguredLocalDirs` 使用环境变量 `LOCAL_DIRS` 获取 YARN 认可的本地目录。

在非 YARN 模式下（或 yarn-client 模式下的 driver），`getConfiguredLocalDirs` 按顺序检查以下环境变量，返回第一个找到的值：

1. `SPARK_EXECUTOR_DIRS`
1. `SPARK_LOCAL_DIRS`
1. `MESOS_DIRECTORY`（仅当未使用外部 Shuffle 服务时）

这些环境变量的值是以逗号分隔的本地目录路径列表。

最后，如果以上环境变量都没有找到，`getConfiguredLocalDirs` 使用配置属性 [spark.local.dir](configuration-properties.md#spark.local.dir)，其默认值为系统属性 `java.io.tmpdir`。

---

以下情况会使用 `getConfiguredLocalDirs`：

* 调用 `DiskBlockManager` 的 [createLocalDirs](storage/DiskBlockManager.md#createLocalDirs) 和 [createLocalDirsForMergedShuffleBlocks](storage/DiskBlockManager.md#createLocalDirsForMergedShuffleBlocks) 时
* 使用 `Utils` 工具[随机获取一个本地根目录](#getLocalDir)以及[在每个本地根目录下创建 spark 目录](#getOrCreateLocalRootDirsImpl)时

## <span id="getLocalDir"> 随机本地目录路径 { #random-local-directory-path }

```scala
getLocalDir(
  conf: SparkConf): String
```

`getLocalDir` 从[配置的本地根目录](#getOrCreateLocalRootDirs)中随机取一个目录路径

如果没有定义任何本地目录，`getLocalDir` 会抛出 `IOException`：

```text
Failed to get a temp directory under [[configuredLocalDirs]].
```

以下情况会使用 `getLocalDir`：

* 使用 `SparkEnv` 工具[为 driver 创建基础 SparkEnv](SparkEnv.md#create) 时
* 使用 `Utils` 工具执行 [fetchFile](#fetchFile) 时
* [创建](DriverLogger.md#localLogFile) `DriverLogger` 时
* 从 `RocksDBStateStoreProvider`（Spark Structured Streaming）获取 `RocksDB` 时
* 调用 `PythonBroadcast`（PySpark）的 `readObject` 时
* 调用 `AggregateInPandasExec`（PySpark）的 `doExecute` 时
* 调用 `EvalPythonExec`（PySpark）的 `doExecute` 时
* 调用 `WindowInPandasExec`（PySpark）的 `doExecute` 时
* 从 `PythonForeachWriter`（PySpark）获取 `UnsafeRowBuffer` 时
* 调用 `Client`（Spark on YARN）的 `prepareLocalResources` 和 `createConfArchive` 时

## <span id="getOrCreateLocalRootDirs"><span id="localRootDirs"> localRootDirs 内部字段 { #localrootdirs-registry }

`Utils` 工具使用内部字段 `localRootDirs`，使 [getOrCreateLocalRootDirsImpl](#getOrCreateLocalRootDirsImpl) 只在首次请求时执行一次。

通过 `getOrCreateLocalRootDirs` 方法可以获取 `localRootDirs`。

```scala
getOrCreateLocalRootDirs(
  conf: SparkConf): Array[String]
```

以下情况会使用 `getOrCreateLocalRootDirs`：

* 使用 `Utils` 执行 [getLocalDir](#getLocalDir) 时
* 请求 `Worker`（[Spark Standalone]({{ book.spark_standalone }}/Worker)）启动 executor 时

### <span id="getOrCreateLocalRootDirsImpl"> 在每个本地根目录下创建 spark 目录 { #creating-spark-directory-in-every-local-root-directory }

```scala
getOrCreateLocalRootDirsImpl(
  conf: SparkConf): Array[String]
```

`getOrCreateLocalRootDirsImpl` 在每个[本地存储根目录](#getConfiguredLocalDirs)下创建一个 `spark-[randomUUID]` 目录，并注册一个关闭钩子，在关闭时删除这些目录。

如果某个本地根目录是 URI（带 scheme），`getOrCreateLocalRootDirsImpl` 会记录如下 WARN 日志：

```text
The configured local directories are not expected to be URIs;
however, got suspicious values [[uris]].
Please check your configured local directories.
```

## <span id="LOCAL_SCHEME"> 本地 URI Scheme { #local-uri-scheme }

`Utils` 为集群中 worker 节点本地可用的文件定义了 URI scheme `local`。

以下情况会使用 URL scheme `local`：

* 使用 `Utils` 执行 [isLocalUri](#isLocalUri) 时
* 使用 `Client`（Spark on YARN）时

## <span id="isLocalUri"> isLocalUri { #islocaluri }

```scala
isLocalUri(
  uri: String): Boolean
```

当 URI 是 `local:` URI（即给定的 `uri` 以 scheme [local:](#LOCAL_SCHEME) 开头）时，`isLocalUri` 为 `true`。

以下情况会使用 `isLocalUri`：

* FIXME

## <span id="getCurrentUserName"> getCurrentUserName { #getcurrentusername }

```scala
getCurrentUserName(): String
```

`getCurrentUserName` 获取启动 SparkContext.md[SparkContext] 实例的用户名。

NOTE: 之后可以通过 SparkContext.md#sparkUser[SparkContext.sparkUser] 获取它。

在内部，它读取环境变量 SparkContext.md#SPARK_USER[SPARK_USER]；如果未设置，则退回到 Hadoop Security API 的 `UserGroupInformation.getCurrentUser().getShortUserName()`。

NOTE: 这是 Spark 依赖 Hadoop API 运行的又一处。

## <span id="localHostName"> localHostName { #localhostname }

```scala
localHostName(): String
```

`localHostName` 确定本地主机名。

它先检查环境变量 `SPARK_LOCAL_HOSTNAME` 的值。如果未定义，则用 `SPARK_LOCAL_IP` 查找主机名（通过 `InetAddress.getByName`）。如果这个也未定义，则调用 `InetAddress.getLocalHost` 获取主机名。

NOTE: SparkContext.md#creating-instance[创建 `SparkContext`] 时会执行 `Utils.localHostName`，它也用于计算 spark-driver.md#spark_driver_host[Spark 属性 spark.driver.host] 的默认值。

## <span id="getUserJars"> getUserJars { #getuserjars }

```scala
getUserJars(
  conf: SparkConf): Seq[String]
```

`getUserJars` 返回配置属性 [spark.jars](configuration-properties.md#spark.jars) 中的非空条目。

以下情况会使用 `getUserJars`：

* [创建](SparkContext-creating-instance-internals.md#_jars) `SparkContext` 时

## <span id="extractHostPortFromSparkUrl"> extractHostPortFromSparkUrl { #extracthostportfromsparkurl }

```scala
extractHostPortFromSparkUrl(
  sparkUrl: String): (String, Int)
```

`extractHostPortFromSparkUrl` 用输入的 `sparkUrl` 创建一个 Java [URI]({{ java.api }}/java/net/URI.html)，并取出其中的主机和端口部分。

`extractHostPortFromSparkUrl` 断言输入的 `sparkURL` 使用 **spark** scheme。

对于无法解析的 spark URL，`extractHostPortFromSparkUrl` 会抛出 `SparkException`：

```text
Invalid master URL: [sparkUrl]
```

以下情况会使用 `extractHostPortFromSparkUrl`：

* 调用 `StandaloneSubmitRequestServlet` 的 `buildDriverDescription` 时
* 请求 `RpcAddress` [从 Spark master URL 中提取 RpcAddress](rpc/RpcAddress.md#fromSparkURL)时

## isDynamicAllocationEnabled { #isDynamicAllocationEnabled }

```scala
isDynamicAllocationEnabled(
  conf: SparkConf): Boolean
```

`isDynamicAllocationEnabled` 检查是否启用了 [Executor 动态分配](dynamic-allocation/index.md)（`true` 为启用，`false` 为未启用）。

---

以下条件全部满足时，`isDynamicAllocationEnabled` 为真（`true`）：

1. 配置属性 [spark.dynamicAllocation.enabled](dynamic-allocation/configuration-properties.md#spark.dynamicAllocation.enabled) 为 `true`
1. [spark.master](configuration-properties.md#spark.master) 不是 `local`

---

以下情况会使用 `isDynamicAllocationEnabled`：

* 创建 `SparkContext`（以[启动 ExecutorAllocationManager](SparkContext-creating-instance-internals.md#ExecutorAllocationManager)）时
* 从 `TaskResourceProfile` 获取[自定义 executor 资源](stage-level-scheduling/TaskResourceProfile.md#getCustomExecutorResources)时
* [创建](stage-level-scheduling/ResourceProfileManager.md#dynamicEnabled) `ResourceProfileManager` 时
* 调用 `DAGScheduler` 的 [checkBarrierStageWithDynamicAllocation](scheduler/DAGScheduler.md#checkBarrierStageWithDynamicAllocation) 时
* 调用 `TaskSchedulerImpl` 的 [resourceOffers](scheduler/TaskSchedulerImpl.md#resourceOffers) 时
* 调用 `SchedulerBackendUtils` 的 [getInitialTargetExecutorNumber](scheduler/SchedulerBackendUtils.md#getInitialTargetExecutorNumber) 时
* 调用 `StandaloneSchedulerBackend`（[Spark Standalone]({{ book.spark_standalone }}/StandaloneSchedulerBackend#start)）的 `start` 时（用于报告）
* 创建 `ExecutorPodsAllocator`（[Spark on Kubernetes]({{ book.spark_k8s }}/ExecutorPodsAllocator#onNewSnapshots)）时（`maxPVCs`）
* 创建 `ApplicationMaster`（Spark on YARN）时（`maxNumExecutorFailures`）
* 调用 `YarnSchedulerBackend`（Spark on YARN）的 `getShufflePushMergerLocations` 时

## <span id="checkAndGetK8sMasterUrl"> checkAndGetK8sMasterUrl { #checkandgetk8smasterurl }

```scala
checkAndGetK8sMasterUrl(
  rawMasterURL: String): String
```

`checkAndGetK8sMasterUrl`……FIXME

以下情况会使用 `checkAndGetK8sMasterUrl`：

* 调用 `SparkSubmit` 的 [prepareSubmitEnvironment](tools/spark-submit/SparkSubmit.md#prepareSubmitEnvironment) 时（针对 Kubernetes 集群管理器）

## <span id="fetchFile"> 拉取文件 { #fetching-file }

```scala
fetchFile(
  url: String,
  targetDir: File,
  conf: SparkConf,
  securityMgr: SecurityManager,
  hadoopConf: Configuration,
  timestamp: Long,
  useCache: Boolean): File
```

`fetchFile`……FIXME

以下情况会使用 `fetchFile`：

* 调用 `SparkContext` 的 SparkContext.md#addFile[addFile] 时

* 调用 `Executor` 的 executor:Executor.md#updateDependencies[updateDependencies] 时

* 调用 Spark Standalone 的 `DriverRunner` 的 `downloadUserJar` 时

## <span id="isPushBasedShuffleEnabled"> isPushBasedShuffleEnabled { #ispushbasedshuffleenabled }

```scala
isPushBasedShuffleEnabled(
  conf: SparkConf,
  isDriver: Boolean,
  checkSerializer: Boolean = true): Boolean
```

`isPushBasedShuffleEnabled` 从给定的 [SparkConf](SparkConf.md) 中读取配置属性 [spark.shuffle.push.enabled](configuration-properties.md#PUSH_BASED_SHUFFLE_ENABLED) 的值。

如果为 `false`，`isPushBasedShuffleEnabled` 不做任何事，同样返回 `false`。

否则，`isPushBasedShuffleEnabled` 根据以下条件返回是否能够使用[基于推送的 shuffle](push-based-shuffle.md)：

1. 使用了[外部 Shuffle 服务](external-shuffle-service/index.md)（即 [spark.shuffle.service.enabled](external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 为 `true`）
1. [spark.master](configuration-properties.md#spark.master) 为 `yarn`
1. （仅当启用 `checkSerializer` 时）[spark.serializer](configuration-properties.md#spark.serializer) 指定的 [Serializer](serializer/Serializer.md) 的 [supportsRelocationOfSerializedObjects](serializer/Serializer.md#supportsRelocationOfSerializedObjects) 返回 `true`
1. [spark.io.encryption.enabled](configuration-properties.md#spark.io.encryption.enabled) 为 `false`

如果启用了配置属性 [spark.shuffle.push.enabled](configuration-properties.md#PUSH_BASED_SHUFFLE_ENABLED)，但不满足上述条件，`isPushBasedShuffleEnabled` 会记录如下 WARN 日志：

```text
Push-based shuffle can only be enabled
when the application is submitted to run in YARN mode,
with external shuffle service enabled, IO encryption disabled,
and relocation of serialized objects supported.
```

以下情况会使用 `isPushBasedShuffleEnabled`：

* 调用 `ShuffleDependency` 的 [canShuffleMergeBeEnabled](rdd/ShuffleDependency.md#canShuffleMergeBeEnabled) 时
* [创建](scheduler/MapOutputTrackerMaster.md#pushBasedShuffleEnabled) `MapOutputTrackerMaster` 时
* [创建](scheduler/MapOutputTrackerWorker.md#fetchMergeResult) `MapOutputTrackerWorker` 时
* [创建](scheduler/DAGScheduler.md#pushBasedShuffleEnabled) `DAGScheduler` 时
* 使用 `ShuffleBlockPusher` 工具创建线程池 `BLOCK_PUSHER_POOL` 时
* 调用 `BlockManager` 的 [initialize](storage/BlockManager.md#initialize) 和 [registerWithExternalShuffleServer](storage/BlockManager.md#registerWithExternalShuffleServer) 时
* [创建](storage/BlockManagerMasterEndpoint.md#pushBasedShuffleEnabled) `BlockManagerMasterEndpoint` 时
* 调用 `DiskBlockManager` 的 [createLocalDirsForMergedShuffleBlocks](storage/DiskBlockManager.md#createLocalDirsForMergedShuffleBlocks) 时

## 日志 { #logging }

为 `org.apache.spark.util.Utils` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.util.Utils=ALL
```

参见[日志](spark-logging.md)。

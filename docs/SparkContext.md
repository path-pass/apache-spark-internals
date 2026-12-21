# SparkContext { #sparkcontext }

`SparkContext` 是 Apache Spark（执行引擎）所有组件的入口，因此也是 Spark 应用程序的核心。事实上，只有（直接或间接）使用了 SparkContext 的应用程序，才能算作 Spark 应用程序。

![SparkContext 充当 Spark 应用程序的 master](images/diagrams/sparkcontext-services.png)

!!! important
    每个 JVM 中应该只有一个活动的 `SparkContext`，Spark 开发者应该使用 [SparkContext.getOrCreate](#getOrCreate) 工具方法来共享它（例如在多个线程之间）。

## 创建实例 { #creating-instance }

创建 `SparkContext` 需要以下参数：

* <span id="config"> [SparkConf](SparkConf.md)

`SparkContext` 可以直接创建，也可以通过 [getOrCreate](#getOrCreate) 工具方法间接创建。

创建过程中，`SparkContext` 会[设置核心服务](SparkContext-creating-instance-internals.md)，并与集群管理器建立连接。

## <span id="checkpointDir"> 检查点目录 { #checkpoint-directory }

`SparkContext` 定义了内部字段 `checkpointDir`，用于保存检查点目录的路径。

[创建](#creating-instance) `SparkContext` 时，`checkpointDir` 未定义（`None`），之后通过 setCheckpointDir 设置。

[可靠检查点](rdd/RDD.md#checkpoint)需要 `checkpointDir`。

`checkpointDir` 可以通过 [getCheckpointDir](#getCheckpointDir) 访问。

### <span id="getCheckpointDir"> getCheckpointDir { #getcheckpointdir }

```scala
getCheckpointDir: Option[String]
```

`getCheckpointDir` 返回 [checkpointDir](#checkpointDir)。

以下情况会使用 `getCheckpointDir`：

* 从 `ReliableRDDCheckpointData` 获取[检查点路径](rdd/ReliableRDDCheckpointData.md#checkpointPath)时

## <span id="submitMapStage"> 提交 MapStage 以供执行 { #submitting-mapstage-for-execution }

```scala
submitMapStage[K, V, C](
  dependency: ShuffleDependency[K, V, C]): SimpleFutureAction[MapOutputStatistics]
```

`submitMapStage` 请求 DAGScheduler [提交](scheduler/DAGScheduler.md#submitMapStage)给定的 [ShuffleDependency](rdd/ShuffleDependency.md) 以供执行（最终产生一个 [MapOutputStatistics](scheduler/MapOutputStatistics.md)）。

以下情况会使用 `submitMapStage`：

* 执行一元物理算子 `ShuffleExchangeExec`（[Spark SQL]({{ book.spark_sql }}/physical-operators/ShuffleExchangeExec#mapOutputStatisticsFuture)）时

## <span id="ExecutorMetricsSource"><span id="_executorMetricsSource"> ExecutorMetricsSource { #executormetricssource }

如果启用了 [spark.metrics.executorMetricsSource.enabled](metrics/configuration-properties.md#spark.metrics.executorMetricsSource.enabled)，`SparkContext` 会在[初始化](#creating-instance)过程中创建一个 [ExecutorMetricsSource](executor/ExecutorMetricsSource.md)。

`SparkContext` 调用 `ExecutorMetricsSource` 的 [register](executor/ExecutorMetricsSource.md#register) 方法，向 [MetricsSystem](SparkEnv.md#metricsSystem) 注册。

`SparkContext` 使用 `ExecutorMetricsSource` 创建 Heartbeater。

## 服务 { #services }

* <span id="executorAllocationManager"><span id="_executorAllocationManager"><span id="ExecutorAllocationManager"> [ExecutorAllocationManager](dynamic-allocation/ExecutorAllocationManager.md)（可选）

* <span id="schedulerBackend"> [SchedulerBackend](scheduler/SchedulerBackend.md)

## <span id="_resourceProfileManager"><span id="ResourceProfileManager"> ResourceProfileManager { #resourceprofilemanager }

[初始化](#creating-instance)过程中，`SparkContext` 会创建一个 [ResourceProfileManager](stage-level-scheduling/ResourceProfileManager.md)。

### <span id="resourceProfileManager"> resourceProfileManager { #resourceprofilemanager_1 }

```scala
resourceProfileManager: ResourceProfileManager
```

`resourceProfileManager` 返回 [ResourceProfileManager](#_resourceProfileManager)。

以下情况会使用 `resourceProfileManager`：

* 创建 `KubernetesClusterSchedulerBackend`（[Spark on Kubernetes]({{ book.spark_k8s }}/KubernetesClusterSchedulerBackend)）时
* _其他_

## <span id="_driverLogger"><span id="DriverLogger"> DriverLogger { #driverlogger }

[初始化](#creating-instance)过程中，`SparkContext` 可能会[创建一个 DriverLogger](DriverLogger.md#apply)。

在 postApplicationStart 中，`SparkContext` 调用 `DriverLogger` 的 [startSync](DriverLogger.md#startSync)。

## <span id="appStatusSource"> AppStatusSource { #appstatussource }

[初始化](#creating-instance)过程中，`SparkContext` 会根据配置属性 [spark.metrics.appStatusSource.enabled](metrics/configuration-properties.md#spark.metrics.appStatusSource.enabled) 决定是否[创建 AppStatusSource](status/AppStatusSource.md)。

`SparkContext` 使用 `AppStatusSource` 创建 [AppStatusStore](#_statusStore)。

如果配置了 `AppStatusSource`，`SparkContext` 会把它[注册](metrics/MetricsSystem.md#registerSource)到 [MetricsSystem](SparkEnv.md#metricsSystem)。

## <span id="_statusStore"><span id="AppStatusStore"> AppStatusStore { #appstatusstore }

[初始化](#creating-instance)过程中，`SparkContext` 会使用自身和 [AppStatusSource](#appStatusSource) [创建一个 AppStatusStore](status/AppStatusStore.md#createLiveStore)。

`SparkContext` 从 `AppStatusStore` 获取 [AppStatusListener](status/AppStatusStore.md#listener)，并请求 LiveListenerBus [把它添加到应用程序状态队列](scheduler/LiveListenerBus.md#addToStatusQueue)。

`SparkContext` 使用 `AppStatusStore` 创建以下对象：

* [SparkStatusTracker](#_statusTracker)
* SparkUI

在 stop 中会调用 `AppStatusStore` 的 status/AppStatusStore.md#close。

### <span id="statusStore"> statusStore { #statusstore }

```scala
statusStore: AppStatusStore
```

`statusStore` 返回 [AppStatusStore](#_statusStore)。

以下情况会使用 `statusStore`：

* 调用 `SparkContext` 的 getRDDStorageInfo 时
* 调用 `ConsoleProgressBar` 的 [refresh](ConsoleProgressBar.md#refresh) 时
* 调用 `HiveThriftServer2` 的 `createListenerAndUI` 时
* 从 `SharedState`（[Spark SQL]({{ book.spark_sql }}/SharedState)）获取 `SQLAppStatusStore` 和 `StreamingQueryStatusListener` 时

## <span id="_statusTracker"><span id="SparkStatusTracker"> SparkStatusTracker { #sparkstatustracker }

[初始化](#creating-instance)过程中，`SparkContext` 会使用自身和 [AppStatusStore](#_statusStore) 创建一个 [SparkStatusTracker](SparkStatusTracker.md)。

### <span id="statusTracker"> statusTracker { #statustracker }

```scala
statusTracker: SparkStatusTracker
```

`statusTracker` 返回 [SparkStatusTracker](#_statusTracker)。

## <span id="localProperties"><span id="getLocalProperties"><span id="setLocalProperties"><span id="setLocalProperty"> 本地属性 { #local-properties }

```scala
localProperties: InheritableThreadLocal[Properties]
```

`SparkContext` 使用一个保存线程本地属性键值对的 `InheritableThreadLocal`（[Java]({{ java.api }}/java/lang/InheritableThreadLocal.html)），把额外信息从 driver 上的父线程传递给子线程。

开发者可以通过 [SparkContext.setLocalProperty](#setLocalProperty) 和 SparkContext.getLocalProperty 使用 `localProperties`。

本地属性可以通过 [TaskContext.getLocalProperty](scheduler/TaskContext.md#getLocalProperty) 访问。

[SparkListener](SparkListener.md) 可以通过以下事件访问本地属性：

* [SparkListenerJobStart](SparkListenerEvent.md#SparkListenerJobStart)
* [SparkListenerStageSubmitted](SparkListenerEvent.md#SparkListenerStageSubmitted)

`SparkContext` 执行以下操作时会向下传递 `localProperties`：

* [运行作业](#runJob)（进而让 DAGScheduler 在[运行作业](scheduler/DAGScheduler.md#runJob)时可以使用这些本地属性）
* 运行近似作业
* 提交作业
* [提交 MapStage](#submitMapStage)

`DAGScheduler` 在调度以下对象时会向下传递本地属性：

* [ShuffleMapTask](scheduler/ShuffleMapTask.md#localProperties)
* [ResultTask](scheduler/ResultTask.md#localProperties)
* [TaskSet](scheduler/TaskSet.md#properties)

Spark（Core）定义了以下本地属性。

名称 | 默认值 | 设置方法
-----|---------------|-------------
 <span id="LONG_FORM"> `callSite.long` |
 <span id="SHORT_FORM"><span id="setCallSite"> `callSite.short` | | `SparkContext.setCallSite`
 <span id="SPARK_JOB_DESCRIPTION"><span id="setJobDescription"> `spark.job.description` | [callSite.short](#SHORT_FORM) | `SparkContext.setJobDescription` <br> (`SparkContext.setJobGroup`)
 <span id="SPARK_JOB_INTERRUPT_ON_CANCEL"> `spark.job.interruptOnCancel` | | `SparkContext.setJobGroup`
 <span id="SPARK_JOB_GROUP_ID"><span id="setJobGroup"> `spark.jobGroup.id` | | `SparkContext.setJobGroup`
 <span id="SPARK_SCHEDULER_POOL"> `spark.scheduler.pool` | |

## <span id="shuffleDriverComponents"><span id="_shuffleDriverComponents"> ShuffleDriverComponents { #shuffledrivercomponents }

[初始化](#creating-instance)过程中，`SparkContext` 会创建一个 [ShuffleDriverComponents](shuffle/ShuffleDriverComponents.md)。

`SparkContext` [加载 ShuffleDataIO](shuffle/ShuffleDataIOUtils.md#loadShuffleDataIO)，再从中获取 [ShuffleDriverComponents](shuffle/ShuffleDataIO.md#driver)。`SparkContext` 请求 `ShuffleDriverComponents` 执行[初始化](shuffle/ShuffleDriverComponents.md)操作。

以下情况会使用 `ShuffleDriverComponents`：

* [创建](rdd/ShuffleDependency.md) `ShuffleDependency` 时
* `SparkContext` 创建 ContextCleaner（如果已启用）时

`SparkContext` 停止时会请求 `ShuffleDriverComponents` 执行[清理](shuffle/ShuffleDriverComponents.md)操作。

## 静态文件 { #static-files }

### <span id="addFile"> addFile { #addfile }

```scala
addFile(
  path: String,
  recursive: Boolean): Unit
// recursive = false
addFile(
  path: String): Unit
```

首先，`addFile` 校验给定 `path` 的 scheme。对于没有 scheme 的路径，`addFile` 把它转换为规范形式。对于 scheme 为 local 的路径，`addFile` 会记录如下 WARN 日志并退出。

```text
File with 'local' scheme is not supported to add to file server, since it is already available on every node.
```
对于其他 scheme 的路径，`addFile` 根据给定路径创建一个 Hadoop Path。

如果路径是 HTTP、HTTPS 或 FTP URI，`addFile` 会校验该 URL。

如果路径是本地目录，但不是在本地模式下运行，`addFile` 会抛出带有以下消息的 `SparkException`。

```text
addFile does not support local directories when not running local mode.
```

如果路径是目录，但没有开启 `recursive` 标志，`addFile` 会抛出带有以下消息的 `SparkException`。

```text
Added file $hadoopPath is a directory and recursive is not turned on.
```

最后，`addFile` 把文件（连同当前时间戳）添加到内部注册表 [addedFiles](#addedFiles) 中：

* 对于新文件，`addFile` 会记录如下 INFO 日志，将[文件拉取](Utils.md#fetchFile)到根目录（不使用缓存），然后执行 [postEnvironmentUpdate](#postEnvironmentUpdate)。

    ```text
    Added file [path] at [key] with timestamp [timestamp]
    ```

* 对于已经添加过的文件，`addFile` 会记录如下 WARN 日志：

    ```text
    The path [path] has been added already. Overwriting of added paths is not supported in the current version.
    ```

以下情况会使用 `addFile`：

* [创建](SparkContext-creating-instance-internals.md#addFile) `SparkContext` 时

### <span id="listFiles"> listFiles { #listfiles }

```scala
listFiles(): Seq[String]
```

`listFiles` 返回[已添加的文件](#addedFiles)。

### <span id="addedFiles"> 内部注册表 addedFiles { #addedfiles-internal-registry }

```scala
addedFiles: Map[String, Long]
```

`addedFiles` 是静态文件的集合，记录每个文件[添加](#addFile)时的时间戳。

以下情况会使用 `addedFiles`：

* 调用 `SparkContext` 的 [postEnvironmentUpdate](#postEnvironmentUpdate) 和 [listFiles](#listFiles) 时
* [创建](scheduler/TaskSetManager.md) `TaskSetManager` 或调用其 [resourceOffer](scheduler/TaskSetManager.md#resourceOffer) 方法时

### <span id="files"><span id="_files"> files { #files }

```scala
files: Seq[String]
```

`files` 是由配置属性 [spark.files](configuration-properties.md#spark.files) 定义的文件路径集合。

## <span id="postEnvironmentUpdate"> 发布 SparkListenerEnvironmentUpdate 事件 { #posting-sparklistenerenvironmentupdate-event }

```scala
postEnvironmentUpdate(): Unit
```

`postEnvironmentUpdate`……FIXME

以下情况会使用 `postEnvironmentUpdate`：

* 调用 `SparkContext` 的 [addFile](#addFile) 和 addJar 时

## <span id="getOrCreate"> getOrCreate 工具方法 { #getorcreate-utility }

```scala
getOrCreate(): SparkContext
getOrCreate(
  config: SparkConf): SparkContext
```

`getOrCreate`……FIXME

## <span id="_plugins"><span id="PluginContainer"> PluginContainer { #plugincontainer }

[初始化](#creating-instance)过程中，`SparkContext` 会创建一个 [PluginContainer](plugins/PluginContainer.md)。

使用 [PluginContainer.apply](plugins/PluginContainer.md#apply) 工具方法为 `SparkContext` 所在的 driver 创建 `PluginContainer`。

随后会用 applicationId 调用 `PluginContainer` 的 [registerMetrics](plugins/PluginContainer.md#registerMetrics)。

调用 `SparkContext` 的 stop 时，会调用 `PluginContainer` 的 [shutdown](plugins/PluginContainer.md#shutdown)。

## <span id="createTaskScheduler"> 创建 SchedulerBackend 和 TaskScheduler { #creating-schedulerbackend-and-taskscheduler }

```scala
createTaskScheduler(
  sc: SparkContext,
  master: String,
  deployMode: String): (SchedulerBackend, TaskScheduler)
```

`createTaskScheduler` 根据给定的 master URL 和部署模式创建 [SchedulerBackend](scheduler/SchedulerBackend.md) 和 [TaskScheduler](scheduler/TaskScheduler.md)。

![SparkContext 创建任务调度器和调度后端](images/diagrams/sparkcontext-createtaskscheduler.png)

在内部，`createTaskScheduler` 根据给定的 master URL 选择相应的实现。

`createTaskScheduler` 接受以下 master URL：

* `local`：只有 1 个线程的本地模式
* `local[n]` 或 `local[*]`：有 `n` 个线程的本地模式
* `local[n, m]` 或 `local[*, m]`：有 `n` 个线程、允许 `m` 次失败的本地模式
* `spark://hostname:port`：用于 Spark Standalone
* `local-cluster[n, m, z]`：本地集群，有 `n` 个 worker，每个 worker 有 `m` 个核心，内存大小为 `z`
* 其他 URL 直接交给 [getClusterManager](#getClusterManager)，用于加载外部集群管理器（如果有的话）

[创建](#creating-instance) `SparkContext` 时会使用 `createTaskScheduler`。

## <span id="getClusterManager"> 加载 ExternalClusterManager { #loading-externalclustermanager }

```scala
getClusterManager(
  url: String): Option[ExternalClusterManager]
```

`getClusterManager` 使用 Java 的 [ServiceLoader]({{ java.api }}/java/util/ServiceLoader.html) 查找并加载[支持](scheduler/ExternalClusterManager.md#canCreate)给定 master URL 的 [ExternalClusterManager](scheduler/ExternalClusterManager.md)。

!!! note "ExternalClusterManager 服务发现"
    要让 [ServiceLoader]({{ java.api }}/java/util/ServiceLoader.html) 找到 [ExternalClusterManager](scheduler/ExternalClusterManager.md)，必须通过以下文件注册它们：
    
    ```text
    META-INF/services/org.apache.spark.scheduler.ExternalClusterManager
    ```

找到多个集群管理器时，`getClusterManager` 会抛出 `SparkException`：

```text
Multiple external cluster managers registered for the url [url]: [serviceLoaders]
```

从 `SparkContext` 获取 [SchedulerBackend 和 TaskScheduler](#createTaskScheduler) 时会使用 `getClusterManager`。

## 运行作业（同步） { #runJob }

```scala
runJob[T, U: ClassTag](
  rdd: RDD[T],
  func: (TaskContext, Iterator[T]) => U): Array[U]
runJob[T, U: ClassTag](
  rdd: RDD[T],
  processPartition: (TaskContext, Iterator[T]) => U,
  resultHandler: (Int, U) => Unit): Unit
runJob[T, U: ClassTag](
  rdd: RDD[T],
  func: (TaskContext, Iterator[T]) => U,
  partitions: Seq[Int]): Array[U]
runJob[T, U: ClassTag]( // (1)!
  rdd: RDD[T],
  func: (TaskContext, Iterator[T]) => U,
  partitions: Seq[Int],
  resultHandler: (Int, U) => Unit): Unit
runJob[T, U: ClassTag](
  rdd: RDD[T],
  func: Iterator[T] => U): Array[U]
runJob[T, U: ClassTag](
  rdd: RDD[T],
  processPartition: Iterator[T] => U,
  resultHandler: (Int, U) => Unit): Unit
runJob[T, U: ClassTag](
  rdd: RDD[T],
  func: Iterator[T] => U,
  partitions: Seq[Int]): Array[U]
```

1. 请求 DAGScheduler [运行作业](scheduler/DAGScheduler.md#runJob)

![执行行动操作](images/spark-runjob.png)

`runJob` 确定[调用点](#getCallSite)，并[清理](#clean)给定的 `func` 函数。

`runJob` 会记录如下 INFO 日志：

```text
Starting job: [callSite]
```

启用 [spark.logLineage](configuration-properties.md#spark.logLineage) 时，`runJob` 从给定的 `RDD` 获取[递归依赖](rdd/RDD.md#toDebugString)，并记录如下 INFO 日志：

```text
RDD's recursive dependencies:
[toDebugString]
```

`runJob` 使用以下参数请求 DAGScheduler [运行作业](scheduler/DAGScheduler.md#runJob)：

* 给定的 `rdd`
* 给定的 `func`（已经过[清理](#clean)）
* 给定的 `partitions`
* [调用点](#getCallSite)
* 给定的 `resultHandler` 函数（_过程_）
* [本地属性](#localProperties)

!!! note
    `runJob` 会一直阻塞，直到作业结束（无论成功与否）。

如果有 ConsoleProgressBar，`runJob` 会调用它的 [finishAll](ConsoleProgressBar.md#finishAll)。

最后，`runJob` 调用给定 `RDD` 的 [doCheckpoint](rdd/RDD.md#doCheckpoint)。

### 演示 { #runJob-demo }

`runJob` 本质上是在 RDD 的全部或部分分区上执行 `func` 函数，并以数组形式返回结果（每个元素是一个分区的结果）。

```scala
sc.setLocalProperty("callSite.short", "runJob Demo")

val partitionsNumber = 4
val rdd = sc.parallelize(
  Seq("hello world", "nice to see you"),
  numSlices = partitionsNumber)

import org.apache.spark.TaskContext
val func = (t: TaskContext, ss: Iterator[String]) => 1
val result = sc.runJob(rdd, func)
assert(result.length == partitionsNumber)

sc.clearCallSite()
```

## <span id="getCallSite"> 调用点 { #call-site }

```scala
getCallSite(): CallSite
```

`getCallSite`……FIXME

以下情况会使用 `getCallSite`：

* 调用 `SparkContext` 的 broadcast、[runJob](#runJob)、runApproximateJob、submitJob 和 [submitMapStage](#submitMapStage) 时
* 调用 `AsyncRDDActions` 的 [takeAsync](rdd/AsyncRDDActions.md) 时
* [创建](rdd/RDD.md) `RDD` 时

## <span id="clean"> 闭包清理 { #closure-cleaning }

```scala
clean(
  f: F,
  checkSerializable: Boolean = true): F
```

`clean` 使用工具方法 `ClosureCleaner.clean` 清理给定的闭包 `f`。

!!! tip
    为 `org.apache.spark.util.ClosureCleaner` logger 启用 `DEBUG` 日志级别，即可查看该类的内部运行情况。

    在 `conf/log4j.properties` 中添加以下内容：

    ```
    log4j.logger.org.apache.spark.util.ClosureCleaner=DEBUG
    ```

    参见[日志](spark-logging.md)。

在 `DEBUG` 日志级别下，日志中会出现以下消息：

```text
+++ Cleaning closure [func] ([func.getClass.getName]) +++
 + declared fields: [declaredFields.size]
     [field]
 ...
+++ closure [func] ([func.getClass.getName]) is now cleaned +++
```

## 最大并发任务数 { #maxNumConcurrentTasks }

```scala
maxNumConcurrentTasks(
  rp: ResourceProfile): Int
```

`maxNumConcurrentTasks` 从 [SchedulerBackend](#schedulerBackend) 获取在给定 [ResourceProfile](stage-level-scheduling/ResourceProfile.md) 下[可以并发启动的最大任务数](scheduler/SchedulerBackend.md#maxNumConcurrentTasks)。

---

以下情况会使用 `maxNumConcurrentTasks`：

* 调用 `DAGScheduler` 的 [checkBarrierStageWithNumSlots](scheduler/DAGScheduler.md#checkBarrierStageWithNumSlots) 时

## withScope { #withScope }

```scala
withScope[U](
  body: => U): U
```

`withScope` 将当前 `SparkContext` 作为参数，调用 `RDDOperationScope` 的 [withScope](rdd/RDDOperationScope.md#withScope) 方法。

!!! note
    大多数（甚至全部）`SparkContext` API 算子都使用了 `withScope`。

## 查找 RDD 分区的首选位置 { #getPreferredLocs }

```scala
getPreferredLocs(
  rdd: RDD[_],
  partition: Int): Seq[TaskLocation]
```

`getPreferredLocs` 从 DAGScheduler 获取指定 [RDD](rdd/RDD.md) 中分区 `partition` 的[首选位置](scheduler/DAGScheduler.md#getPreferredLocs)。

!!! note
    RDD 分区的 **首选位置** 也称为 *放置偏好* 或 *本地性偏好*。

---

以下情况会使用 `getPreferredLocs`：

* 调用 `CoalescedRDDPartition` 的 `localFraction` 时
* 调用 `DefaultPartitionCoalescer` 的 `currPrefLocs` 时
* 调用 `PartitionerAwareUnionRDD` 的 `currPrefLocs` 时

## 日志 { #logging }

为 `org.apache.spark.SparkContext` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.SparkContext.name = org.apache.spark.SparkContext
logger.SparkContext.level = all
```

参见[日志](spark-logging.md)。

<!---
## 待审校

SparkContext 提供以下功能：

* 获取 Spark 应用程序的当前状态
    * SparkEnv
    * SparkConf
    * 部署环境（即 master URL）
    * 应用程序名称
    * 执行尝试的唯一标识符
    * 部署模式
    * 默认并行度：用户创建 RDD 时没有显式指定分区数，就用它作为 RDD 的[分区](rdd/spark-rdd-partitions.md)数。
    * Spark 用户
    * SparkContext 的创建时间（毫秒）
    * Web UI 的 URL
    * Spark 版本
    * 存储状态

* 设置配置
    * master URL
    * [本地属性](#localProperties)
    * [设置本地属性以对 Spark 作业分组](#setJobGroup)
    * 默认日志级别

* 创建分布式实体
    * RDDs
    * 累加器
    * 广播变量

* 访问各种服务，例如 [AppStatusStore](#statusStore)、TaskScheduler、[LiveListenerBus](scheduler/LiveListenerBus.md)、[BlockManager](storage/BlockManager.md)、[SchedulerBackend](scheduler/SchedulerBackend.md)、[ShuffleManager](shuffle/ShuffleManager.md) 以及可选的 ContextCleaner。

* [同步运行作业](#runJob)
* 异步提交作业
* 取消作业
* 取消阶段
* 指定自定义的调度后端、TaskScheduler 和 DAGScheduler
* [闭包清理](#closure-cleaning)
* 访问持久化的 RDD
* 取消持久化 RDD，即把 RDD 标记为非持久化
* 注册 SparkListener
* 可编程的动态分配

!!! tip

    参阅 [org.apache.spark.SparkContext](http://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.SparkContext) 的 scaladoc。

### <span id="unpersistRDD"> 从 BlockManagerMaster 移除 RDD 数据块

```scala
unpersistRDD(
  rddId: Int,
  blocking: Boolean = true): Unit
```

`unpersistRDD` 请求 `BlockManagerMaster` [移除该 RDD 的数据块](storage/BlockManagerMaster.md)（由 `rddId` 指定）。

!!! note

    `unpersistRDD` 使用 `SparkEnv` [访问当前的 `BlockManager`](SparkEnv.md#blockManager)，再由它[访问当前的 `BlockManagerMaster`](storage/BlockManager.md#master)。

`unpersistRDD` 从注册表 persistentRdds 中移除 `rddId`。

最后，`unpersistRDD` 向 LiveListenerBus 事件总线发布一个 [SparkListenerUnpersistRDD](SparkListener.md)（包含 `rddId`）。

!!! note

    以下情况会使用 `unpersistRDD`：

    * `ContextCleaner` 执行 [doCleanupRDD](core/ContextCleaner.md#doCleanupRDD) 时
    * SparkContext 取消持久化某个 RDD（即把 RDD 标记为非持久化）时

## Spark 应用程序的唯一标识符：方法 `applicationId` { #applicationId }

!!! caution

    FIXME

## 内部方法 `postApplicationStart` { #postApplicationStart }

```scala
postApplicationStart(): Unit
```

`postApplicationStart`……FIXME

只有在创建 `SparkContext` 时才会使用 `postApplicationStart`。

## 方法 `postApplicationEnd` { #postApplicationEnd }

!!! caution

    FIXME

## 方法 `clearActiveContext` { #clearActiveContext }

!!! caution

    FIXME

## 访问持久化的 RDD：方法 `getPersistentRDDs` { #getPersistentRDDs }

```scala
getPersistentRDDs: Map[Int, RDD[_]]
```

`getPersistentRDDs` 返回通过 [cache](rdd/spark-rdd-caching.md#cache) 把自身标记为持久化的 RDD 集合。

在内部，`getPersistentRDDs` 返回内部注册表 persistentRdds。

## 取消作业：方法 `cancelJob` { #cancelJob }

```scala
cancelJob(jobId: Int)
```

`cancelJob` 请求 `DAGScheduler` [取消一个 Spark 作业](scheduler/DAGScheduler.md#cancelJob)。

## 取消阶段：方法 `cancelStage` { #cancelStage }

```scala
cancelStage(stageId: Int): Unit
cancelStage(stageId: Int, reason: String): Unit
```

`cancelStage` 只是请求 `DAGScheduler` [取消一个 Spark 阶段](scheduler/DAGScheduler.md#cancelJob)（可附带 `reason`）。

!!! note

    `StagesTab` [处理用户在 Web UI 中发出的杀死阶段请求](webui/StagesTab.md)时，会使用 `cancelStage`。

## <span id="dynamic-allocation"> 可编程的动态分配

SparkContext 提供以下方法，作为 [Executor 动态分配](dynamic-allocation/index.md)的开发者 API：

* requestExecutors
* killExecutors
* requestTotalExecutors
* （私有！）getExecutorIds

### 申请新的 executor：方法 `requestExecutors` { #requestExecutors }

```scala
requestExecutors(numAdditionalExecutors: Int): Boolean
```

`requestExecutors` 向 [CoarseGrainedSchedulerBackend](scheduler/CoarseGrainedSchedulerBackend.md) 申请 `numAdditionalExecutors` 个 executor。

### 请求杀死 executor：方法 `killExecutors` { #killExecutors }

```scala
killExecutors(executorIds: Seq[String]): Boolean
```

!!! caution

    FIXME

### 申请 executor 总数：方法 `requestTotalExecutors` { #requestTotalExecutors }

```scala
requestTotalExecutors(
  numExecutors: Int,
  localityAwareTasks: Int,
  hostToLocalTaskCount: Map[String, Int]): Boolean
```

`requestTotalExecutors` 是一个 `private[spark]` 方法，它[向粗粒度调度后端申请确切数量的 executor](scheduler/CoarseGrainedSchedulerBackend.md#requestTotalExecutors)。

!!! note

    它只适用于[粗粒度调度后端](scheduler/CoarseGrainedSchedulerBackend.md)。

对其他调度后端调用时，日志中会出现如下 WARN 消息：

```text
Requesting executors is only supported in coarse-grained mode
```

## <span id="getExecutorIds"> executor ID

`getExecutorIds` 是一个 `private[spark]` 方法，属于 [ExecutorAllocationClient 契约](dynamic-allocation/ExecutorAllocationClient.md)。它只是[把调用转交给当前的粗粒度调度后端，即调用 `getExecutorIds`](scheduler:CoarseGrainedSchedulerBackend.md#getExecutorIds)。

!!! important
    它只适用于[粗粒度调度后端](scheduler:CoarseGrainedSchedulerBackend.md)。

对其他调度后端调用时，日志中会出现如下 WARN 消息：

```text
Requesting executors is only supported in coarse-grained mode
```

!!! caution

    FIXME 为什么 SparkContext 要为粗粒度调度后端实现该方法？为什么调用该方法时 SparkContext 不抛出异常？似乎没有人使用它（！）

### 获取已有的 SparkContext 或创建新的 SparkContext：方法 `getOrCreate` { #getOrCreate }

```scala
getOrCreate(): SparkContext
getOrCreate(conf: SparkConf): SparkContext
```

`getOrCreate` 方法用于获取已有的 SparkContext，或创建一个新的 SparkContext。

```scala
import org.apache.spark.SparkContext
val sc = SparkContext.getOrCreate()

// Using an explicit SparkConf object
import org.apache.spark.SparkConf
val conf = new SparkConf()
  .setMaster("local[*]")
  .setAppName("SparkMe App")
val sc = SparkContext.getOrCreate(conf)
```

无参数的 `getOrCreate` 方法要求通过 [spark-submit](tools/spark-submit/index.md) 指定两个必需的 Spark 设置：master 和应用程序名称。

### 构造器 { #constructors }

```scala
SparkContext()
SparkContext(conf: SparkConf)
SparkContext(master: String, appName: String, conf: SparkConf)
SparkContext(
  master: String,
  appName: String,
  sparkHome: String = null,
  jars: Seq[String] = Nil,
  environment: Map[String, String] = Map())
```

可以使用这四个构造器创建 SparkContext 实例。

```scala
import org.apache.spark.SparkConf
val conf = new SparkConf()
  .setMaster("local[*]")
  .setAppName("SparkMe App")

import org.apache.spark.SparkContext
val sc = new SparkContext(conf)
```

Spark 上下文启动时，日志中会出现如下 INFO 消息（夹杂在来自各个 Spark 服务的其他消息之间）：

```
Running Spark version 2.0.0-SNAPSHOT
```

!!! note

    单个 JVM 中只能运行一个 SparkContext（参见 [SPARK-2243 Support multiple SparkContexts in the same JVM](https://issues.apache.org/jira/browse/SPARK-2243)）。在 JVM 中共享对 SparkContext 的访问，就是在 Spark 内部共享数据的方案（无需借助外部数据存储等其他数据共享手段）。

## 应用程序名称：方法 `appName` { #appName }

```scala
appName: String
```

`appName` 返回必需设置 [spark.app.name](SparkConf.md) 的值。

!!! note

    以下情况会使用 `appName`：`SparkDeploySchedulerBackend` 启动时、[`SparkUI` 创建 Web UI](webui/SparkUI.md#createLiveUI) 时、执行 `postApplicationStart` 时。此外，Mesos 和 Spark Streaming 的检查点机制也会使用 `appName`。

## 执行尝试的唯一标识符：方法 `applicationAttemptId` { #applicationAttemptId }

```scala
applicationAttemptId: Option[String]
```

`applicationAttemptId` 返回 Spark 应用程序本次执行尝试的唯一标识符。

!!! note

    以下情况会使用 `applicationAttemptId`：

    * 创建 [ShuffleMapTask](scheduler/ShuffleMapTask.md#creating-instance) 和 [ResultTask](scheduler/ResultTask.md#creating-instance) 时

    * SparkContext 宣告 Spark 应用程序已启动时

## 所有 BlockManager 的存储状态：方法 `getExecutorStorageStatus` { #getExecutorStorageStatus }

```scala
getExecutorStorageStatus: Array[StorageStatus]
```

`getExecutorStorageStatus` 从 [`BlockManagerMaster`](storage/BlockManagerMaster.md) 获取所有 [BlockManager](storage/BlockManager.md) 的存储状态。

!!! note

    `getExecutorStorageStatus` 是一个开发者 API。

以下情况会使用 `getExecutorStorageStatus`：

* 从 `SparkContext` 获取[缓存 RDD 的存储状态](#getRDDStorageInfo)时

* 从 `SparkStatusTracker` 获取[已知的 executor](SparkStatusTracker.md#getExecutorInfos)时

## 按名称获取 Schedulable（Pool）：方法 `getPoolForName` { #getPoolForName }

```scala
getPoolForName(pool: String): Option[Schedulable]
```

`getPoolForName` 按 `pool` 名称返回一个 [Schedulable](scheduler/Schedulable.md)（如果存在）。

!!! note

    `getPoolForName` 属于开发者 API，将来可能会变化。

在内部，它从 [TaskScheduler 获取根池](scheduler/TaskScheduler.md#rootPool)，并[按 `pool` 名称查找 `Schedulable`](scheduler/Pool.md#schedulableNameToSchedulable)。

它只用于[在 Web UI 中显示某个阶段的调度池详情](webui/PoolPage.md)。

## 所有可调度池：方法 `getAllPools` { #getAllPools }

```scala
getAllPools: Seq[Schedulable]
```

`getAllPools` 收集 [TaskScheduler.rootPool](scheduler/TaskScheduler.md#contract) 中的 [Pool](scheduler/Pool.md)。

!!! note

    `TaskScheduler.rootPool` 是 [TaskScheduler 契约](scheduler/TaskScheduler.md#contract)的一部分。

!!! note

    `getAllPools` 属于开发者 API。

!!! caution

    FIXME 该方法在哪里使用？

!!! note

    使用 FAIR 调度模式时，`getAllPools` 用于为 [Web UI 的 Stages 标签页](webui/AllStagesPage.md)计算池名称。

## 默认并行度 { #defaultParallelism }

```scala
defaultParallelism: Int
```

`defaultParallelism` 从 TaskScheduler 获取[默认并行度](scheduler/TaskScheduler.md#defaultParallelism)。

!!! note

    *默认并行度* 指用户创建 RDD 时没有显式指定分区数的情况下，RDD 的[分区](rdd/spark-rdd-partitions.md)数。

!!! note

    `defaultParallelism` 用于 SparkContext.parallelize、`SparkContext.range` 和 SparkContext.makeRDD（以及 Spark Streaming 的 `DStream.countByValue`、`DStream.countByValueAndWindow` 等）。

    `defaultParallelism` 还用于实例化 [HashPartitioner](rdd/HashPartitioner.md)，以及用于确定 [HadoopRDD](rdd/HadoopRDD.md) 的最小分区数。

## 当前的 Spark 调度器（又称 TaskScheduler）：属性 `taskScheduler` { #taskScheduler }

```scala
taskScheduler: TaskScheduler
taskScheduler_=(ts: TaskScheduler): Unit
```

`taskScheduler` 管理（即读取或写入）内部属性 _taskScheduler。

## 获取 Spark 版本：属性 `version` { #version }

```scala
version: String
```

`version` 返回该 SparkContext 使用的 Spark 版本。

## 方法 `makeRDD` { #makeRDD }

!!! caution

    FIXME

## 异步提交作业：方法 `submitJob` { #submitJob }

```scala
submitJob[T, U, R](
  rdd: RDD[T],
  processPartition: Iterator[T] => U,
  partitions: Seq[Int],
  resultHandler: (Int, U) => Unit,
  resultFunc: => R): SimpleFutureAction[R]
```

`submitJob` 以异步、非阻塞的方式向 [DAGScheduler](scheduler/DAGScheduler.md#submitJob) 提交作业。

它清理输入的函数参数 `processPartition`，并返回一个持有 [JobWaiter](scheduler/JobWaiter.md) 实例的 [SimpleFutureAction](rdd/spark-rdd-actions.md) 实例。

!!! caution

    FIXME `resultFunc` 是什么？

以下地方会使用它：

* [AsyncRDDActions](rdd/spark-rdd-actions.md#AsyncRDDActions) 的方法
* Spark Streaming 的 ReceiverTrackerEndpoint.startReceiver

## Spark 配置 { #spark-configuration }

!!! caution

    FIXME

## SparkContext 与 RDD { #sparkcontext-and-rdd }

使用 Spark 上下文创建 RDD（参见“创建 RDD”）。

RDD 创建后，就属于创建它的 Spark 上下文，并完全归其所有。按照设计，RDD 不能在多个 SparkContext 之间共享。

**Spark 上下文为 RDD 提供了生存空间。**

![](images/diagrams/sparkcontext-rdds.png)

## <span id="parallelize"></span>创建 RDD：方法 `parallelize` { #creating-rdds }

SparkContext 可以从多种输入源创建各种 RDD，例如：

* Scala 的集合，例如 `sc.parallelize(0 to 100)`
* 本地或远程文件系统，例如 `sc.textFile("README.md")`
* 通过 `sc.newAPIHadoopFile` 使用任意 Hadoop `InputSource`

参见 [RDD：弹性分布式数据集](rdd/index.md)中的[创建 RDD](rdd/index.md#creating-rdds)。

## 取消持久化 RDD（把 RDD 标记为非持久化）：方法 `unpersist` { #unpersist }

!!! caution

    FIXME

`unpersist` 从 master 的 [Block Manager](storage/BlockManager.md) 中移除 RDD（调用 `removeRdd(rddId: Int, blocking: Boolean)`），并从内部映射 persistentRdds 中移除它。

最后，它向 `listenerBus` 发布 [SparkListenerUnpersistRDD](SparkListener.md) 消息。

## 设置检查点目录：方法 `setCheckpointDir` { #setCheckpointDir }

```scala
setCheckpointDir(directory: String)
```

`setCheckpointDir` 方法用于设置检查点目录……FIXME

!!! caution

    FIXME

## 注册累加器：方法 `register` { #register }

```scala
register(acc: AccumulatorV2[_, _]): Unit
register(acc: AccumulatorV2[_, _], name: String): Unit
```

`register` 注册[累加器](accumulators/index.md) `acc`。还可以为累加器指定一个 `name`。

!!! tip

    可以使用专门的方法创建 long、double 和集合类型的内置累加器。

在内部，`register` 向当前 SparkContext [注册累加器 `acc`](accumulators/index.md#register)。

## <span id="longAccumulator"></span><span id="doubleAccumulator"></span><span id="collectionAccumulator"></span>创建内置累加器 { #creating-accumulators }

```scala
longAccumulator: LongAccumulator
longAccumulator(name: String): LongAccumulator
doubleAccumulator: DoubleAccumulator
doubleAccumulator(name: String): DoubleAccumulator
collectionAccumulator[T]: CollectionAccumulator[T]
collectionAccumulator[T](name: String): CollectionAccumulator[T]
```

可以使用 `longAccumulator`、`doubleAccumulator` 或 `collectionAccumulator` 为简单值和集合值创建并注册[累加器](accumulators/index.md)。

`longAccumulator` 返回零值为 `0` 的 [LongAccumulator](accumulators/index.md#LongAccumulator)。

`doubleAccumulator` 返回零值为 `0.0` 的 [DoubleAccumulator](accumulators/index.md#DoubleAccumulator)。

`collectionAccumulator` 返回零值为 `java.util.List[T]` 的 [CollectionAccumulator](accumulators/index.md#CollectionAccumulator)。

```text
scala> val acc = sc.longAccumulator
acc: org.apache.spark.util.LongAccumulator = LongAccumulator(id: 0, name: None, value: 0)

scala> val counter = sc.longAccumulator("counter")
counter: org.apache.spark.util.LongAccumulator = LongAccumulator(id: 1, name: Some(counter), value: 0)

scala> counter.value
res0: Long = 0

scala> sc.parallelize(0 to 9).foreach(n => counter.add(n))

scala> counter.value
res3: Long = 45
```

输入参数 `name` 用于为累加器命名，使其显示在 [Spark UI](webui/StagePage.md#accumulators) 中（Stages 标签页中相应阶段的详情页上）。

![Spark UI 中的累加器](images/webui/spark-webui-accumulators.png)

!!! tip
    可以使用 [register](#register) 方法注册自定义累加器。

## 创建广播变量：方法 broadcast { #broadcast }

```scala
broadcast[T](
  value: T): Broadcast[T]
```

broadcast 方法创建一个 [Broadcast](broadcast-variables/Broadcast.md)。它是一块共享内存，其 `value`（作为广播数据块）先存放在 driver 上，之后存放在所有 Spark executor 上。

```text
val sc: SparkContext = ???
scala> val hello = sc.broadcast("hello")
hello: org.apache.spark.broadcast.Broadcast[String] = Broadcast(0)
```

Spark 只把该值向 Spark executor 传输 _一次_，当广播变量被多次使用时，任务可以共享它，而不会产生重复的网络传输。

![向 executor 广播值](images/sparkcontext-broadcast-executors.png)

在内部，broadcast 向 `BroadcastManager` 请求一个[新的广播变量](broadcast-variables/BroadcastManager.md#newBroadcast)。

!!! note

    当前的 `BroadcastManager` 可以通过属性 [`SparkEnv.broadcastManager`](SparkEnv.md#broadcastManager) 获取，它始终是 [BroadcastManager](broadcast-variables/BroadcastManager.md)（只是根据运行位置，即 driver 内部还是 executor 内部，有少量内部配置差异）。

日志中会出现如下 INFO 消息：

```text
Created broadcast [id] from [callSite]
```

如果定义了 `ContextCleaner`，[新的广播变量会被注册以便清理](core/ContextCleaner.md)。

!!! note

    Spark 不支持广播 RDD。

    ```
    scala> sc.broadcast(sc.range(0, 10))
    java.lang.IllegalArgumentException: requirement failed: Can not directly broadcast RDDs; instead, call collect() and broadcast the result.
      at scala.Predef$.require(Predef.scala:224)
      at org.apache.spark.SparkContext.broadcast(SparkContext.scala:1392)
      ... 48 elided
    ```

创建后，广播变量（以及其他数据块）会在 Web UI 中按 executor 和 driver 分别显示。

![Web UI 的 Executors 标签页中的广播变量](images/spark-broadcast-webui-executors-rdd-blocks.png)

## 把 JAR 分发给 worker { #jars }

通过 `SparkContext.addJar` 指定的 jar 会被复制到所有 worker 节点。

配置项 `spark.jars` 是以逗号分隔的 jar 路径列表，这些 jar 会包含在该 SparkContext 执行的所有任务中。路径可以是本地文件、HDFS（或其他 Hadoop 支持的文件系统）中的文件、HTTP、HTTPS 或 FTP URI，也可以是表示每个 worker 节点上文件的 `local:/path`。

```
scala> sc.addJar("build.sbt")
15/11/11 21:54:54 Added JAR build.sbt at http://192.168.1.4:49427/jars/build.sbt with timestamp 1447275294457
```

!!! caution

    FIXME 为什么 addJar 使用 HttpFileServer？

### 作为应用程序级计数器的 SparkContext

SparkContext 记录以下内容：

<span id="nextShuffleId"></span>

* shuffle ID：使用内部计数器 `nextShuffleId`，用于向 [Shuffle 服务](shuffle/ShuffleManager.md)[注册 shuffle 依赖](scheduler/ShuffleMapStage.md)。

## <span id="stopping"></span>停止 SparkContext：方法 `stop` { #stop }

```scala
stop(): Unit
```

`stop` 停止 SparkContext。

在内部，`stop` 打开内部标志 `stopped`。如果已经停止，日志中会出现如下 INFO 消息：

```
SparkContext already stopped.
```

然后，`stop` 执行以下操作：

1. 从 `ShutdownHookManager` 中移除 `_shutdownHookRef`
2. （向 LiveListenerBus 事件总线）发布 `SparkListenerApplicationEnd`
3. [停止 Web UI](webui/SparkUI.md#stop)
4. [请求 `MetricSystem` 报告指标](metrics/MetricsSystem.md#report)（来自所有已注册的 sink）
5. [停止 `ContextCleaner`](core/ContextCleaner.md#stop)
6. [请求 `ExecutorAllocationManager` 停止](dynamic-allocation/ExecutorAllocationManager.md#stop)
7. 如果 `LiveListenerBus` 已经启动，[请求 `LiveListenerBus` 停止](scheduler/LiveListenerBus.md#stop)
8. [请求 `EventLoggingListener` 停止](history-server/EventLoggingListener.md#stop)
9. [请求 `DAGScheduler` 停止](scheduler/DAGScheduler.md#stop)
10. [请求 RpcEnv 停止 `HeartbeatReceiver` 端点](rpc/index.md)
11. [请求 `ConsoleProgressBar` 停止](ConsoleProgressBar.md#stop)
12. 清除对 `TaskScheduler` 的引用，即把 `_taskScheduler` 设为 `null`
13. [请求 `SparkEnv` 停止](SparkEnv.md)，并清除 `SparkEnv`
14. 清除标志 `SPARK_YARN_MODE`
15. 清除活跃的 SparkContext

最后，日志中会出现如下 INFO 消息：

```
Successfully stopped SparkContext
```

## <span id="addSparkListener"> 注册 SparkListener

```scala
addSparkListener(
  listener: SparkListenerInterface): Unit
```

`addSparkListener` 注册一个自定义的 [SparkListenerInterface](SparkListenerInterface.md)。

!!! note
    也可以使用配置属性 [spark.extraListeners](configuration-properties.md#spark.extraListeners) 以声明方式注册自定义监听器。

## 自定义 SchedulerBackend、TaskScheduler 和 DAGScheduler { #custom-schedulers }

默认情况下，SparkContext 使用 `private[spark]` 类 `org.apache.spark.scheduler.DAGScheduler`。你也可以自行实现 DAGScheduler，并通过 `private[spark]` 方法 `SparkContext.dagScheduler_=(ds: DAGScheduler)` 指定该实现。

`SchedulerBackend` 和 `TaskScheduler` 也是如此，分别使用方法 `schedulerBackend_=(sb: SchedulerBackend)` 和 `taskScheduler_=(ts: TaskScheduler)`。

!!! caution

    FIXME 把它改成一个进阶练习。

## 事件 { #events }

Spark 上下文启动时，会触发 [SparkListenerEnvironmentUpdate](SparkListener.md) 和 [SparkListenerApplicationStart](SparkListener.md) 消息。

参见 [SparkContext 的初始化](#creating-instance)一节。

## <span id="setting-default-log-level"></span>设置默认日志级别：方法 `setLogLevel` { #setLogLevel }

```scala
setLogLevel(logLevel: String)
```

`setLogLevel` 用于设置 Spark 应用程序（例如 [Spark shell](tools/spark-shell.md)）的根日志级别。

在内部，`setLogLevel` 调用 [org.apache.log4j.LogManager.getRootLogger().setLevel(level)](http://logging.apache.org/log4j/2.x/log4j-api/apidocs/org/apache/logging/log4j/Level.html#toLevel(java.lang.String)`[org.apache.log4j.Level.toLevel(logLevel)] that it then uses to set using `http://logging.apache.org/log4j/2.x/log4j-api/apidocs/org/apache/logging/log4j/LogManager.html#getRootLogger())。

!!! tip

    可以直接使用 [org.apache.log4j.LogManager.getLogger()](http://logging.apache.org/log4j/2.x/log4j-api/apidocs/org/apache/logging/log4j/LogManager.html#getLogger()) 设置日志级别。

    ```scala
    LogManager.getLogger("org").setLevel(Level.OFF)
    ```

## Hadoop 配置 { #hadoopConfiguration }

[创建 SparkContext](#creating-instance) 时，也会创建一个 Hadoop 配置（即 [org.apache.hadoop.conf.Configuration](https://hadoop.apache.org/docs/current/api/org/apache/hadoop/conf/Configuration.html) 的实例，可通过 `_hadoopConfiguration` 获取）。

!!! note

    使用的是 SparkHadoopUtil.get.newConfiguration。

如果提供了 SparkConf，就按上述方式用它构建配置；否则返回默认的 `Configuration` 对象。

如果 `AWS_ACCESS_KEY_ID` 和 `AWS_SECRET_ACCESS_KEY` 都可用，会为 Hadoop 配置设置以下各项：

* `fs.s3.awsAccessKeyId`、`fs.s3n.awsAccessKeyId` 和 `fs.s3a.access.key` 设为 `AWS_ACCESS_KEY_ID` 的值
* `fs.s3.awsSecretAccessKey`、`fs.s3n.awsSecretAccessKey` 和 `fs.s3a.secret.key` 设为 `AWS_SECRET_ACCESS_KEY` 的值

每个 `spark.hadoop.` 设置都会成为该配置中的一项设置，其键去掉前缀 `spark.hadoop.`。

`spark.buffer.size` 的值（默认值：`65536`）用作 `io.file.buffer.size` 的值。

## `listenerBus`：事件总线 `LiveListenerBus` { #listenerBus }

`listenerBus` 是一个 [LiveListenerBus](scheduler/LiveListenerBus.md) 对象，用作向 [driver](driver.md) 上的其他服务宣告事件的机制。

`LiveListenerBus` 在创建 `SparkContext` 时创建并启动；由于它是单 JVM 事件总线，只在 driver 上使用。

## SparkContext 的创建时间：属性 `startTime` { #startTime }

```scala
startTime: Long
```

`startTime` 是[创建 SparkContext](#creating-instance) 的时间（毫秒）。

```scala
scala> sc.startTime
res0: Long = 1464425605653
```

## 取消作业组：方法 `cancelJobGroup` { #cancelJobGroup }

```scala
cancelJobGroup(groupId: String)
```

`cancelJobGroup` 请求 `DAGScheduler` [取消一组活跃的 Spark 作业](scheduler/DAGScheduler.md#cancelJobGroup)。

!!! note

    只有 `SparkExecuteStatementOperation` 执行 `cancel` 时才会使用 `cancelJobGroup`。

## 取消所有正在运行和已调度的作业：方法 `cancelAllJobs` { #cancelAllJobs }

!!! caution

    FIXME

!!! note

    终止 [spark-shell](tools/spark-shell.md) 时（例如使用 Ctrl+C，以便进而终止所有活跃的 Spark 作业），或终止 `SparkSQLCLIDriver` 时，会使用 `cancelAllJobs`。

## ContextCleaner { #cleaner }

```scala
cleaner: Option[ContextCleaner]
```

SparkContext 可能定义了一个 [ContextCleaner](core/ContextCleaner.md)。

启用配置属性 [spark.cleaner.referenceTracking](configuration-properties.md#spark.cleaner.referenceTracking) 时，创建 `SparkContext` 的同时会创建 `ContextCleaner`。

## 在内部注册表 persistentRdds 中注册 RDD：内部方法 `persistRDD` { #persistRDD }

```scala
persistRDD(rdd: RDD[_]): Unit
```

`persistRDD` 在内部注册表 persistentRdds 中注册 `rdd`。

!!! note

    只有在[持久化 `RDD` 或为其设置本地检查点](rdd/index.md)时，才会使用 `persistRDD`。

## 获取缓存 RDD 的存储状态（以 RDDInfo 形式）：方法 `getRDDStorageInfo` { #getRDDStorageInfo }

```scala
getRDDStorageInfo: Array[RDDInfo] // <1>
getRDDStorageInfo(filter: RDD[_] => Boolean): Array[RDDInfo]  // <2>
```

1. Spark 开发者 API 的一部分，它使用 <2> 且不过滤任何 RDD

`getRDDStorageInfo` 从注册表 persistentRdds 中取出所有匹配 `filter` 的 RDD，并创建一组 [RDDInfo](storage/RDDInfo.md) 实例。

`getRDDStorageInfo`……FIXME

最后，`getRDDStorageInfo` 只返回已缓存的 RDD（即内存和磁盘大小之和以及已缓存的分区数都大于 `0`）。

以下情况会使用 `getRDDStorageInfo`：

* 从 `RDD` 获取 [RDD 血缘图](rdd/lineage.md#toDebugString)时

## 访问 AppStatusStore { #statusStore }

```scala
statusStore: AppStatusStore
```

statusStore 返回当前的 [AppStatusStore](status/AppStatusStore.md)。

以下情况会使用 statusStore：

* 调用 SparkContext 的 [getRDDStorageInfo](#getRDDStorageInfo) 时

* 调用 `ConsoleProgressBar` 的 [refresh](ConsoleProgressBar.md#refresh) 时

* 从 SharedState（Spark SQL）获取 SQLAppStatusStore 时

## 获取 Web UI 的 URL：方法 `uiWebUrl` { #uiWebUrl }

```scala
uiWebUrl: Option[String]
```

`uiWebUrl` 从 `SparkUI` 获取 [webUrl](webui/WebUI.md#webUrl)。

## 环境变量 { #environment-variables }

**环境变量**

<table markdown="1">
<tr markdown="1">
<th markdown="span">环境变量</th>
<th markdown="span">默认值</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="SPARK_EXECUTOR_MEMORY"></span> `SPARK_EXECUTOR_MEMORY`

</td>
<td markdown="block">

`1024`

</td>
<td markdown="block">

为 Spark executor 分配的内存量，单位为 MB。

参见 [Executor 内存](executor/Executor.md)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="SPARK_USER"></span> `SPARK_USER`

</td>
<td markdown="block">

</td>
<td markdown="block">

运行 SparkContext 的用户。之后可通过 sparkUser 获取。

</td>
</tr>
</table>

## 方法 `addJar` { #addJar-internals }

```scala
addJar(path: String): Unit
```

`addJar`……FIXME

!!! note

    以下情况会使用 `addJar`：……FIXME

## 运行近似作业 { #runApproximateJob }

```scala
runApproximateJob[T, U, R](
  rdd: RDD[T],
  func: (TaskContext, Iterator[T]) => U,
  evaluator: ApproximateEvaluator[U, R],
  timeout: Long): PartialResult[R]
```

runApproximateJob……FIXME

以下情况会使用 runApproximateJob：

* 调用 DoubleRDDFunctions 的 meanApprox 和 sumApprox 时

* 调用 RDD 的 countApprox 和 countByValueApprox 时

## 杀死任务 { #killTaskAttempt }

```scala
killTaskAttempt(
  taskId: Long,
  interruptThread: Boolean = true,
  reason: String = "killed via SparkContext.killTaskAttempt"): Boolean
```

killTaskAttempt 请求 [DAGScheduler](#dagScheduler) [杀死一个任务](scheduler/DAGScheduler.md#killTaskAttempt)。

## 内部方法 checkpointFile { #checkpointFile }

```scala
checkpointFile[T: ClassTag](
  path: String): RDD[T]
```

checkpointFile……FIXME

## 日志 { #logging }

为 `org.apache.spark.SparkContext` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.SparkContext=ALL
```

参见[日志](spark-logging.md)。

## 内部属性 { #internal-properties }

### 查找表 persistentRdds { #persistentRdds }

按 ID 查找持久化/已缓存 RDD 的查找表。

调用 SparkContext 的以下方法时使用：

* persistRDD
* [getRDDStorageInfo](#getRDDStorageInfo)
* getPersistentRDDs
* unpersistRDD

## <span id="createSparkEnv"> 为 driver 创建 SparkEnv

```scala
createSparkEnv(
  conf: SparkConf,
  isLocal: Boolean,
  listenerBus: LiveListenerBus): SparkEnv
```

`createSparkEnv` 使用工具 `SparkEnv` [为 driver 创建 SparkEnv](SparkEnv.md#createDriverEnv)（传入参数和 [numDriverCores](#numDriverCores)）。

### <span id="numDriverCores"> numDriverCores

```scala
numDriverCores(
  master: String,
  conf: SparkConf): Int
```

`numDriverCores`……FIXME
-->

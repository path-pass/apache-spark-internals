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

[创建](#creating-instance) `SparkContext` 时，`checkpointDir` 未定义（`None`），之后通过 [setCheckpointDir](#setCheckpointDir) 设置。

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

`submitMapStage` 请求 [DAGScheduler](#dagScheduler) [提交](scheduler/DAGScheduler.md#submitMapStage)给定的 [ShuffleDependency](rdd/ShuffleDependency.md) 以供执行（最终产生一个 [MapOutputStatistics](scheduler/MapOutputStatistics.md)）。

以下情况会使用 `submitMapStage`：

* 执行一元物理算子 `ShuffleExchangeExec`（[Spark SQL]({{ book.spark_sql }}/physical-operators/ShuffleExchangeExec#mapOutputStatisticsFuture)）时

## <span id="ExecutorMetricsSource"><span id="_executorMetricsSource"> ExecutorMetricsSource { #executormetricssource }

如果启用了 [spark.metrics.executorMetricsSource.enabled](metrics/configuration-properties.md#spark.metrics.executorMetricsSource.enabled)，`SparkContext` 会在[初始化](#creating-instance)过程中创建一个 [ExecutorMetricsSource](executor/ExecutorMetricsSource.md)。

`SparkContext` 调用 `ExecutorMetricsSource` 的 [register](executor/ExecutorMetricsSource.md#register) 方法，向 [MetricsSystem](SparkEnv.md#metricsSystem) 注册。

`SparkContext` 使用 `ExecutorMetricsSource` 创建 [Heartbeater](#_heartbeater)。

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

在 [postApplicationStart](#postApplicationStart) 中，`SparkContext` 调用 `DriverLogger` 的 [startSync](DriverLogger.md#startSync)。

## <span id="appStatusSource"> AppStatusSource { #appstatussource }

[初始化](#creating-instance)过程中，`SparkContext` 会根据配置属性 [spark.metrics.appStatusSource.enabled](metrics/configuration-properties.md#spark.metrics.appStatusSource.enabled) 决定是否[创建 AppStatusSource](status/AppStatusSource.md#createSource)。

`SparkContext` 使用 `AppStatusSource` 创建 [AppStatusStore](#_statusStore)。

如果配置了 `AppStatusSource`，`SparkContext` 会把它[注册](metrics/MetricsSystem.md#registerSource)到 [MetricsSystem](SparkEnv.md#metricsSystem)。

## <span id="_statusStore"><span id="AppStatusStore"> AppStatusStore { #appstatusstore }

[初始化](#creating-instance)过程中，`SparkContext` 会使用自身和 [AppStatusSource](#appStatusSource) [创建一个 AppStatusStore](status/AppStatusStore.md#createLiveStore)。

`SparkContext` 从 `AppStatusStore` 获取 [AppStatusListener](status/AppStatusStore.md#listener)，并请求 [LiveListenerBus](#listenerBus) [把它添加到应用程序状态队列](scheduler/LiveListenerBus.md#addToStatusQueue)。

`SparkContext` 使用 `AppStatusStore` 创建以下对象：

* [SparkStatusTracker](#_statusTracker)
* [SparkUI](#_ui)

在 [stop](#stop) 中会调用 `AppStatusStore` 的 [status/AppStatusStore.md#close](#close)。

### <span id="statusStore"> statusStore { #statusstore }

```scala
statusStore: AppStatusStore
```

`statusStore` 返回 [AppStatusStore](#_statusStore)。

以下情况会使用 `statusStore`：

* 调用 `SparkContext` 的 [getRDDStorageInfo](#getRDDStorageInfo) 时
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

开发者可以通过 [SparkContext.setLocalProperty](#setLocalProperty) 和 [SparkContext.getLocalProperty](#getLocalProperty) 使用 `localProperties`。

本地属性可以通过 [TaskContext.getLocalProperty](scheduler/TaskContext.md#getLocalProperty) 访问。

[SparkListener](SparkListener.md) 可以通过以下事件访问本地属性：

* [SparkListenerJobStart](SparkListenerEvent.md#SparkListenerJobStart)
* [SparkListenerStageSubmitted](SparkListenerEvent.md#SparkListenerStageSubmitted)

`SparkContext` 执行以下操作时会向下传递 `localProperties`：

* [运行作业](#runJob)（进而让 [DAGScheduler](#dagScheduler) 在[运行作业](scheduler/DAGScheduler.md#runJob)时可以使用这些本地属性）
* [运行近似作业](#runApproximateJob)
* [提交作业](#submitJob)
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

`SparkContext` [加载 ShuffleDataIO](shuffle/ShuffleDataIOUtils.md#loadShuffleDataIO)，再从中获取 [ShuffleDriverComponents](shuffle/ShuffleDataIO.md#driver)。`SparkContext` 请求 `ShuffleDriverComponents` 执行[初始化](shuffle/ShuffleDriverComponents.md#initializeApplication)操作。

以下情况会使用 `ShuffleDriverComponents`：

* [创建](rdd/ShuffleDependency.md) `ShuffleDependency` 时
* `SparkContext` 创建 [ContextCleaner](#cleaner)（如果已启用）时

`SparkContext` [停止](#stop)时会请求 `ShuffleDriverComponents` 执行[清理](shuffle/ShuffleDriverComponents.md#cleanupApplication)操作。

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
* [创建](scheduler/TaskSetManager.md#addedFiles) `TaskSetManager` 或调用其 [resourceOffer](scheduler/TaskSetManager.md#resourceOffer) 方法时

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

* 调用 `SparkContext` 的 [addFile](#addFile) 和 [addJar](#addJar) 时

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

随后会用 [applicationId](#applicationId) 调用 `PluginContainer` 的 [registerMetrics](plugins/PluginContainer.md#registerMetrics)。

调用 `SparkContext` 的 [stop](#stop) 时，会调用 `PluginContainer` 的 [shutdown](plugins/PluginContainer.md#shutdown)。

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

1. 请求 [DAGScheduler](#dagScheduler) [运行作业](scheduler/DAGScheduler.md#runJob)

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

`runJob` 使用以下参数请求 [DAGScheduler](#dagScheduler) [运行作业](scheduler/DAGScheduler.md#runJob)：

* 给定的 `rdd`
* 给定的 `func`（已经过[清理](#clean)）
* 给定的 `partitions`
* [调用点](#getCallSite)
* 给定的 `resultHandler` 函数（_过程_）
* [本地属性](#localProperties)

!!! note
    `runJob` 会一直阻塞，直到作业结束（无论成功与否）。

如果有 [ConsoleProgressBar](#progressBar)，`runJob` 会调用它的 [finishAll](ConsoleProgressBar.md#finishAll)。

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

* 调用 `SparkContext` 的 [broadcast](#broadcast)、[runJob](#runJob)、[runApproximateJob](#runApproximateJob)、[submitJob](#submitJob) 和 [submitMapStage](#submitMapStage) 时
* 调用 `AsyncRDDActions` 的 [takeAsync](rdd/AsyncRDDActions.md#takeAsync) 时
* [创建](rdd/RDD.md#creationSite) `RDD` 时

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

`getPreferredLocs` 从 [DAGScheduler](#dagScheduler) 获取指定 [RDD](rdd/RDD.md) 中分区 `partition` 的[首选位置](scheduler/DAGScheduler.md#getPreferredLocs)。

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
## To Be Reviewed

SparkContext offers the following functions:

* Getting current status of a Spark application
** <<env, SparkEnv>>
** <<getConf, SparkConf>>
** <<master, deployment environment (as master URL)>>
** <<appName, application name>>
** <<applicationAttemptId, unique identifier of execution attempt>>
** <<deployMode, deploy mode>>
** <<defaultParallelism, default level of parallelism>> that specifies the number of spark-rdd-partitions.md[partitions] in RDDs when they are created without specifying the number explicitly by a user.
** <<sparkUser, Spark user>>
** <<startTime, the time (in milliseconds) when SparkContext was created>>
** <<uiWebUrl, URL of web UI>>
** <<version, Spark version>>
** <<getExecutorStorageStatus, Storage status>>

* Setting Configuration
** <<master-url, master URL>>
** [Local Properties](#localProperties)
** <<setJobGroup, Setting Local Properties to Group Spark Jobs>>
** <<setting-default-log-level, Default Logging Level>>

* Creating Distributed Entities
** <<creating-rdds, RDDs>>
** <<creating-accumulators, Accumulators>>
** <<broadcast, Broadcast variables>>

* Accessing services, e.g. <<statusStore, AppStatusStore>>, <<taskScheduler, TaskScheduler>>, scheduler:LiveListenerBus.md[], storage:BlockManager.md[BlockManager], scheduler:SchedulerBackend.md[SchedulerBackends], shuffle:ShuffleManager.md[ShuffleManager] and the <<cleaner, optional ContextCleaner>>.

* <<runJob, Running jobs synchronously>>
* <<submitJob, Submitting jobs asynchronously>>
* <<cancelJob, Cancelling a job>>
* <<cancelStage, Cancelling a stage>>
* <<custom-schedulers, Assigning custom Scheduler Backend, TaskScheduler and DAGScheduler>>
* <<closure-cleaning, Closure cleaning>>
* <<getPersistentRDDs, Accessing persistent RDDs>>
* <<unpersist, Unpersisting RDDs, i.e. marking RDDs as non-persistent>>
* <<addSparkListener, Registering SparkListener>>
* <<dynamic-allocation, Programmable Dynamic Allocation>>

TIP: Read the scaladoc of  http://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.SparkContext[org.apache.spark.SparkContext].

### <span id="unpersistRDD"> Removing RDD Blocks from BlockManagerMaster

```scala
unpersistRDD(
  rddId: Int,
  blocking: Boolean = true): Unit
```

`unpersistRDD` requests `BlockManagerMaster` to storage:BlockManagerMaster.md#removeRdd[remove the blocks for the RDD] (given `rddId`).

NOTE: `unpersistRDD` uses `SparkEnv` core:SparkEnv.md#blockManager[to access the current `BlockManager`] that is in turn used to storage:BlockManager.md#master[access the current `BlockManagerMaster`].

`unpersistRDD` removes `rddId` from <<persistentRdds, persistentRdds>> registry.

In the end, `unpersistRDD` posts a SparkListener.md#SparkListenerUnpersistRDD[SparkListenerUnpersistRDD] (with `rddId`) to <<listenerBus, LiveListenerBus Event Bus>>.

[NOTE]
====
`unpersistRDD` is used when:

* `ContextCleaner` does core:ContextCleaner.md#doCleanupRDD[doCleanupRDD]
* SparkContext <<unpersist, unpersists an RDD>> (i.e. marks an RDD as non-persistent)
====

== [[applicationId]] Unique Identifier of Spark Application -- `applicationId` Method

CAUTION: FIXME

== [[postApplicationStart]] `postApplicationStart` Internal Method

[source, scala]
----
postApplicationStart(): Unit
----

`postApplicationStart`...FIXME

`postApplicationStart` is used exclusively when `SparkContext` is created.

== [[postApplicationEnd]] `postApplicationEnd` Method

CAUTION: FIXME

== [[clearActiveContext]] `clearActiveContext` Method

CAUTION: FIXME

== [[getPersistentRDDs]] Accessing persistent RDDs -- `getPersistentRDDs` Method

[source, scala]
----
getPersistentRDDs: Map[Int, RDD[_]]
----

`getPersistentRDDs` returns the collection of RDDs that have marked themselves as persistent via spark-rdd-caching.md#cache[cache].

Internally, `getPersistentRDDs` returns <<persistentRdds, persistentRdds>> internal registry.

== [[cancelJob]] Cancelling Job -- `cancelJob` Method

[source, scala]
----
cancelJob(jobId: Int)
----

`cancelJob` requests `DAGScheduler` scheduler:DAGScheduler.md#cancelJob[to cancel a Spark job].

== [[cancelStage]] Cancelling Stage -- `cancelStage` Methods

[source, scala]
----
cancelStage(stageId: Int): Unit
cancelStage(stageId: Int, reason: String): Unit
----

`cancelStage` simply requests `DAGScheduler` scheduler:DAGScheduler.md#cancelJob[to cancel a Spark stage] (with an optional `reason`).

NOTE: `cancelStage` is used when `StagesTab` spark-webui-StagesTab.md#handleKillRequest[handles a kill request] (from a user in web UI).

## <span id="dynamic-allocation"> Programmable Dynamic Allocation

SparkContext offers the following methods as the developer API for [Dynamic Allocation of Executors](dynamic-allocation/index.md):

* <<requestExecutors, requestExecutors>>
* <<killExecutors, killExecutors>>
* <<requestTotalExecutors, requestTotalExecutors>>
* (private!) <<getExecutorIds, getExecutorIds>>

=== [[requestExecutors]] Requesting New Executors -- `requestExecutors` Method

[source, scala]
----
requestExecutors(numAdditionalExecutors: Int): Boolean
----

`requestExecutors` requests `numAdditionalExecutors` executors from scheduler:CoarseGrainedSchedulerBackend.md[CoarseGrainedSchedulerBackend].

=== [[killExecutors]] Requesting to Kill Executors -- `killExecutors` Method

[source, scala]
----
killExecutors(executorIds: Seq[String]): Boolean
----

CAUTION: FIXME

=== [[requestTotalExecutors]] Requesting Total Executors -- `requestTotalExecutors` Method

[source, scala]
----
requestTotalExecutors(
  numExecutors: Int,
  localityAwareTasks: Int,
  hostToLocalTaskCount: Map[String, Int]): Boolean
----

`requestTotalExecutors` is a `private[spark]` method that scheduler:CoarseGrainedSchedulerBackend.md#requestTotalExecutors[requests the exact number of executors from a coarse-grained scheduler backend].

NOTE: It works for scheduler:CoarseGrainedSchedulerBackend.md[coarse-grained scheduler backends] only.

When called for other scheduler backends you should see the following WARN message in the logs:

```text
Requesting executors is only supported in coarse-grained mode
```

## <span id="getExecutorIds"> Executor IDs

`getExecutorIds` is a `private[spark]` method that is part of [ExecutorAllocationClient contract](dynamic-allocation/ExecutorAllocationClient.md). It simply [passes the call on to the current coarse-grained scheduler backend, i.e. calls `getExecutorIds`](scheduler:CoarseGrainedSchedulerBackend.md#getExecutorIds).

!!! important
    It works for [coarse-grained scheduler backends](scheduler:CoarseGrainedSchedulerBackend.md) only.

When called for other scheduler backends you should see the following WARN message in the logs:

```text
Requesting executors is only supported in coarse-grained mode
```

CAUTION: FIXME Why does SparkContext implement the method for coarse-grained scheduler backends? Why doesn't SparkContext throw an exception when the method is called? Nobody seems to be using it (!)

=== [[getOrCreate]] Getting Existing or Creating New SparkContext -- `getOrCreate` Methods

[source, scala]
----
getOrCreate(): SparkContext
getOrCreate(conf: SparkConf): SparkContext
----

`getOrCreate` methods allow you to get the existing SparkContext or create a new one.

[source, scala]
----
import org.apache.spark.SparkContext
val sc = SparkContext.getOrCreate()

// Using an explicit SparkConf object
import org.apache.spark.SparkConf
val conf = new SparkConf()
  .setMaster("local[*]")
  .setAppName("SparkMe App")
val sc = SparkContext.getOrCreate(conf)
----

The no-param `getOrCreate` method requires that the two mandatory Spark settings - <<master, master>> and <<appName, application name>> - are specified using spark-submit/index.md[spark-submit].

=== [[constructors]] Constructors

[source, scala]
----
SparkContext()
SparkContext(conf: SparkConf)
SparkContext(master: String, appName: String, conf: SparkConf)
SparkContext(
  master: String,
  appName: String,
  sparkHome: String = null,
  jars: Seq[String] = Nil,
  environment: Map[String, String] = Map())
----

You can create a SparkContext instance using the four constructors.

[source, scala]
----
import org.apache.spark.SparkConf
val conf = new SparkConf()
  .setMaster("local[*]")
  .setAppName("SparkMe App")

import org.apache.spark.SparkContext
val sc = new SparkContext(conf)
----

When a Spark context starts up you should see the following INFO in the logs (amongst the other messages that come from the Spark services):

```
Running Spark version 2.0.0-SNAPSHOT
```

NOTE: Only one SparkContext may be running in a single JVM (check out https://issues.apache.org/jira/browse/SPARK-2243[SPARK-2243 Support multiple SparkContexts in the same JVM]). Sharing access to a SparkContext in the JVM is the solution to share data within Spark (without relying on other means of data sharing using external data stores).

== [[appName]] Application Name -- `appName` Method

[source, scala]
----
appName: String
----

`appName` gives the value of the mandatory SparkConf.md#spark.app.name[spark.app.name] setting.

NOTE: `appName` is used when spark-standalone.md#SparkDeploySchedulerBackend[`SparkDeploySchedulerBackend` starts], spark-webui-SparkUI.md#createLiveUI[`SparkUI` creates a web UI], when `postApplicationStart` is executed, and for Mesos and checkpointing in Spark Streaming.

== [[applicationAttemptId]] Unique Identifier of Execution Attempt -- `applicationAttemptId` Method

[source, scala]
----
applicationAttemptId: Option[String]
----

`applicationAttemptId` gives the  unique identifier of the execution attempt of a Spark application.

[NOTE]
====
`applicationAttemptId` is used when:

* scheduler:ShuffleMapTask.md#creating-instance[ShuffleMapTask] and scheduler:ResultTask.md#creating-instance[ResultTask] are created

* SparkContext <<postApplicationStart, announces that a Spark application has started>>
====

== [[getExecutorStorageStatus]] Storage Status (of All BlockManagers) -- `getExecutorStorageStatus` Method

[source, scala]
----
getExecutorStorageStatus: Array[StorageStatus]
----

`getExecutorStorageStatus` storage:BlockManagerMaster.md#getStorageStatus[requests `BlockManagerMaster` for storage status] (of all storage:BlockManager.md[BlockManagers]).

NOTE: `getExecutorStorageStatus` is a developer API.

`getExecutorStorageStatus` is used when:

* `SparkContext` is requested for [storage status of cached RDDs](#getRDDStorageInfo)

* `SparkStatusTracker` is requested for [known executors](SparkStatusTracker.md#getExecutorInfos)

== [[getPoolForName]] Schedulable (Pool) by Name -- `getPoolForName` Method

[source, scala]
----
getPoolForName(pool: String): Option[Schedulable]
----

`getPoolForName` returns a spark-scheduler-Schedulable.md[Schedulable] by the `pool` name, if one exists.

NOTE: `getPoolForName` is part of the Developer's API and may change in the future.

Internally, it requests the scheduler:TaskScheduler.md#rootPool[TaskScheduler for the root pool] and spark-scheduler-Pool.md#schedulableNameToSchedulable[looks up the `Schedulable` by the `pool` name].

It is exclusively used to spark-webui-PoolPage.md[show pool details in web UI (for a stage)].

== [[getAllPools]] All Schedulable Pools -- `getAllPools` Method

[source, scala]
----
getAllPools: Seq[Schedulable]
----

`getAllPools` collects the spark-scheduler-Pool.md[Pools] in scheduler:TaskScheduler.md#contract[TaskScheduler.rootPool].

NOTE: `TaskScheduler.rootPool` is part of the scheduler:TaskScheduler.md#contract[TaskScheduler Contract].

NOTE: `getAllPools` is part of the Developer's API.

CAUTION: FIXME Where is the method used?

NOTE: `getAllPools` is used to calculate pool names for spark-webui-AllStagesPage.md#pool-names[Stages tab in web UI] with FAIR scheduling mode used.

== [[defaultParallelism]] Default Level of Parallelism

[source, scala]
----
defaultParallelism: Int
----

`defaultParallelism` requests <<taskScheduler, TaskScheduler>> for the scheduler:TaskScheduler.md#defaultParallelism[default level of parallelism].

NOTE: *Default level of parallelism* specifies the number of spark-rdd-partitions.md[partitions] in RDDs when created without specifying them explicitly by a user.

[NOTE]
====
`defaultParallelism` is used in <<parallelize, SparkContext.parallelize>>, `SparkContext.range` and <<makeRDD, SparkContext.makeRDD>> (as well as Spark Streaming's `DStream.countByValue` and `DStream.countByValueAndWindow` et al.).

`defaultParallelism` is also used to instantiate rdd:HashPartitioner.md[HashPartitioner] and for the minimum number of partitions in rdd:HadoopRDD.md[HadoopRDDs].
====

== [[taskScheduler]] Current Spark Scheduler (aka TaskScheduler) -- `taskScheduler` Property

[source, scala]
----
taskScheduler: TaskScheduler
taskScheduler_=(ts: TaskScheduler): Unit
----

`taskScheduler` manages (i.e. reads or writes) <<_taskScheduler, _taskScheduler>> internal property.

== [[version]] Getting Spark Version -- `version` Property

[source, scala]
----
version: String
----

`version` returns the Spark version this SparkContext uses.

== [[makeRDD]] `makeRDD` Method

CAUTION: FIXME

== [[submitJob]] Submitting Jobs Asynchronously -- `submitJob` Method

[source, scala]
----
submitJob[T, U, R](
  rdd: RDD[T],
  processPartition: Iterator[T] => U,
  partitions: Seq[Int],
  resultHandler: (Int, U) => Unit,
  resultFunc: => R): SimpleFutureAction[R]
----

`submitJob` submits a job in an asynchronous, non-blocking way to scheduler:DAGScheduler.md#submitJob[DAGScheduler].

It cleans the `processPartition` input function argument and returns an instance of spark-rdd-actions.md#FutureAction[SimpleFutureAction] that holds the [JobWaiter](scheduler/JobWaiter.md) instance.

CAUTION: FIXME What are `resultFunc`?

It is used in:

* spark-rdd-actions.md#AsyncRDDActions[AsyncRDDActions] methods
* spark-streaming/spark-streaming.md[Spark Streaming] for spark-streaming/spark-streaming-receivertracker.md#ReceiverTrackerEndpoint-startReceiver[ReceiverTrackerEndpoint.startReceiver]

== [[spark-configuration]] Spark Configuration

CAUTION: FIXME

== [[sparkcontext-and-rdd]] SparkContext and RDDs

You use a Spark context to create RDDs (see <<creating-rdds, Creating RDD>>).

When an RDD is created, it belongs to and is completely owned by the Spark context it originated from. RDDs can't by design be shared between SparkContexts.

.A Spark context creates a living space for RDDs.
image::diagrams/sparkcontext-rdds.png)

== [[creating-rdds]][[parallelize]] Creating RDD -- `parallelize` Method

SparkContext allows you to create many different RDDs from input sources like:

* Scala's collections, i.e. `sc.parallelize(0 to 100)`
* local or remote filesystems, i.e. `sc.textFile("README.md")`
* Any Hadoop `InputSource` using `sc.newAPIHadoopFile`

Read rdd:index.md#creating-rdds[Creating RDDs] in rdd:index.md[RDD - Resilient Distributed Dataset].

== [[unpersist]] Unpersisting RDD (Marking RDD as Non-Persistent) -- `unpersist` Method

CAUTION: FIXME

`unpersist` removes an RDD from the master's storage:BlockManager.md[Block Manager] (calls `removeRdd(rddId: Int, blocking: Boolean)`) and the internal <<persistentRdds, persistentRdds>> mapping.

It finally posts SparkListener.md#SparkListenerUnpersistRDD[SparkListenerUnpersistRDD] message to `listenerBus`.

== [[setCheckpointDir]] Setting Checkpoint Directory -- `setCheckpointDir` Method

[source, scala]
----
setCheckpointDir(directory: String)
----

`setCheckpointDir` method is used to set up the checkpoint directory...FIXME

CAUTION: FIXME

== [[register]] Registering Accumulator -- `register` Methods

[source, scala]
----
register(acc: AccumulatorV2[_, _]): Unit
register(acc: AccumulatorV2[_, _], name: String): Unit
----

`register` registers the `acc` [accumulator](accumulators/index.md). You can optionally give an accumulator a `name`.

TIP: You can create built-in accumulators for longs, doubles, and collection types using <<creating-accumulators, specialized methods>>.

Internally, `register` [registers `acc` accumulator](accumulators/index.md#register) (with the current SparkContext).

== [[creating-accumulators]][[longAccumulator]][[doubleAccumulator]][[collectionAccumulator]] Creating Built-In Accumulators

[source, scala]
----
longAccumulator: LongAccumulator
longAccumulator(name: String): LongAccumulator
doubleAccumulator: DoubleAccumulator
doubleAccumulator(name: String): DoubleAccumulator
collectionAccumulator[T]: CollectionAccumulator[T]
collectionAccumulator[T](name: String): CollectionAccumulator[T]
----

You can use `longAccumulator`, `doubleAccumulator` or `collectionAccumulator` to create and register [accumulators](accumulators/index.md) for simple and collection values.

`longAccumulator` returns [LongAccumulator](accumulators/index.md#LongAccumulator) with the zero value `0`.

`doubleAccumulator` returns [DoubleAccumulator](accumulators/index.md#DoubleAccumulator) with the zero value `0.0`.

`collectionAccumulator` returns [CollectionAccumulator](accumulators/index.md#CollectionAccumulator) with the zero value `java.util.List[T]`.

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

The `name` input parameter allows you to give a name to an accumulator and have it displayed in spark-webui-StagePage.md#accumulators[Spark UI] (under Stages tab for a given stage).

![Accumulators in the Spark UI](images/webui/spark-webui-accumulators.png)

!!! tip
    You can register custom accumulators using [register](#register) methods.

== [[broadcast]] Creating Broadcast Variable -- broadcast Method

[source, scala]
----
broadcast[T](
  value: T): Broadcast[T]
----

broadcast method creates a Broadcast.md[]. It is a shared memory with `value` (as broadcast blocks) on the driver and later on all Spark executors.

```text
val sc: SparkContext = ???
scala> val hello = sc.broadcast("hello")
hello: org.apache.spark.broadcast.Broadcast[String] = Broadcast(0)
```

Spark transfers the value to Spark executors _once_, and tasks can share it without incurring repetitive network transmissions when the broadcast variable is used multiple times.

![Broadcasting a value to executors](images/sparkcontext-broadcast-executors.png)

Internally, broadcast requests `BroadcastManager` for a [new broadcast variable](broadcast-variables/BroadcastManager.md#newBroadcast).

NOTE: The current `BroadcastManager` is available using core:SparkEnv.md#broadcastManager[`SparkEnv.broadcastManager`] attribute and is always [BroadcastManager](broadcast-variables/BroadcastManager.md) (with few internal configuration changes to reflect where it runs, i.e. inside the driver or executors).

You should see the following INFO message in the logs:

```text
Created broadcast [id] from [callSite]
```

If `ContextCleaner` is defined, the core:ContextCleaner.md#[new broadcast variable is registered for cleanup].

[NOTE]
====
Spark does not support broadcasting RDDs.

```
scala> sc.broadcast(sc.range(0, 10))
java.lang.IllegalArgumentException: requirement failed: Can not directly broadcast RDDs; instead, call collect() and broadcast the result.
  at scala.Predef$.require(Predef.scala:224)
  at org.apache.spark.SparkContext.broadcast(SparkContext.scala:1392)
  ... 48 elided
```
====

Once created, the broadcast variable (and other blocks) are displayed per executor and the driver in web UI.

![Broadcast Variables In web UI's Executors Tab](images/spark-broadcast-webui-executors-rdd-blocks.png)

== [[jars]] Distribute JARs to workers

The jar you specify with `SparkContext.addJar` will be copied to all the worker nodes.

The configuration setting `spark.jars` is a comma-separated list of jar paths to be included in all tasks executed from this SparkContext. A path can either be a local file, a file in HDFS (or other Hadoop-supported filesystems), an HTTP, HTTPS or FTP URI, or `local:/path` for a file on every worker node.

```
scala> sc.addJar("build.sbt")
15/11/11 21:54:54 Added JAR build.sbt at http://192.168.1.4:49427/jars/build.sbt with timestamp 1447275294457
```

CAUTION: FIXME Why is HttpFileServer used for addJar?

=== SparkContext as Application-Wide Counter

SparkContext keeps track of:

[[nextShuffleId]]
* shuffle ids using `nextShuffleId` internal counter for scheduler:ShuffleMapStage.md[registering shuffle dependencies] to shuffle:ShuffleManager.md[Shuffle Service].

== [[stop]][[stopping]] Stopping SparkContext -- `stop` Method

[source, scala]
----
stop(): Unit
----

`stop` stops the SparkContext.

Internally, `stop` enables `stopped` internal flag. If already stopped, you should see the following INFO message in the logs:

```
SparkContext already stopped.
```

`stop` then does the following:

1. Removes `_shutdownHookRef` from `ShutdownHookManager`
2. <<postApplicationEnd, Posts a `SparkListenerApplicationEnd`>> (to <<listenerBus, LiveListenerBus Event Bus>>)
3. spark-webui-SparkUI.md#stop[Stops web UI]
4. [Requests `MetricSystem` to report metrics](metrics/MetricsSystem.md#report) (from all registered sinks)
5. core:ContextCleaner.md#stop[Stops `ContextCleaner`]
6. [Requests `ExecutorAllocationManager` to stop](dynamic-allocation/ExecutorAllocationManager.md#stop)
7. If `LiveListenerBus` was started, scheduler:LiveListenerBus.md#stop[requests `LiveListenerBus` to stop]
8. Requests spark-history-server:EventLoggingListener.md#stop[`EventLoggingListener` to stop]
9. Requests scheduler:DAGScheduler.md#stop[`DAGScheduler` to stop]
10. Requests rpc:index.md#stop[RpcEnv to stop `HeartbeatReceiver` endpoint]
11. Requests [`ConsoleProgressBar` to stop](ConsoleProgressBar.md#stop)
12. Clears the reference to `TaskScheduler`, i.e. `_taskScheduler` is `null`
13. Requests core:SparkEnv.md#stop[`SparkEnv` to stop] and clears `SparkEnv`
14. Clears yarn/spark-yarn-client.md#SPARK_YARN_MODE[`SPARK_YARN_MODE` flag]
15. <<clearActiveContext, Clears an active SparkContext>>

Ultimately, you should see the following INFO message in the logs:

```
Successfully stopped SparkContext
```

## <span id="addSparkListener"> Registering SparkListener

```scala
addSparkListener(
  listener: SparkListenerInterface): Unit
```

`addSparkListener` registers a custom [SparkListenerInterface](SparkListenerInterface.md).

!!! note
    Custom listeners can also be registered declaratively using [spark.extraListeners](configuration-properties.md#spark.extraListeners) configuration property.

== [[custom-schedulers]] Custom SchedulerBackend, TaskScheduler and DAGScheduler

By default, SparkContext uses (`private[spark]` class) `org.apache.spark.scheduler.DAGScheduler`, but you can develop your own custom DAGScheduler implementation, and use (`private[spark]`) `SparkContext.dagScheduler_=(ds: DAGScheduler)` method to assign yours.

It is also applicable to `SchedulerBackend` and `TaskScheduler` using `schedulerBackend_=(sb: SchedulerBackend)` and `taskScheduler_=(ts: TaskScheduler)` methods, respectively.

CAUTION: FIXME Make it an advanced exercise.

== [[events]] Events

When a Spark context starts, it triggers SparkListener.md#SparkListenerEnvironmentUpdate[SparkListenerEnvironmentUpdate] and SparkListener.md#SparkListenerApplicationStart[SparkListenerApplicationStart] messages.

Refer to the section <<creating-instance, SparkContext's initialization>>.

== [[setLogLevel]][[setting-default-log-level]] Setting Default Logging Level -- `setLogLevel` Method

[source, scala]
----
setLogLevel(logLevel: String)
----

`setLogLevel` allows you to set the root logging level in a Spark application, e.g. spark-shell.md[Spark shell].

Internally, `setLogLevel` calls ++http://logging.apache.org/log4j/2.x/log4j-api/apidocs/org/apache/logging/log4j/Level.html#toLevel(java.lang.String)++[org.apache.log4j.Level.toLevel(logLevel)] that it then uses to set using ++http://logging.apache.org/log4j/2.x/log4j-api/apidocs/org/apache/logging/log4j/LogManager.html#getRootLogger()++[org.apache.log4j.LogManager.getRootLogger().setLevel(level)].

[TIP]
====
You can directly set the logging level using ++http://logging.apache.org/log4j/2.x/log4j-api/apidocs/org/apache/logging/log4j/LogManager.html#getLogger()++[org.apache.log4j.LogManager.getLogger()].

[source, scala]
----
LogManager.getLogger("org").setLevel(Level.OFF)
----

====

== [[hadoopConfiguration]] Hadoop Configuration

While a <<creating-instance, SparkContext is being created>>, so is a Hadoop configuration (as an instance of https://hadoop.apache.org/docs/current/api/org/apache/hadoop/conf/Configuration.html[org.apache.hadoop.conf.Configuration] that is available as `_hadoopConfiguration`).

NOTE: spark-SparkHadoopUtil.md#newConfiguration[SparkHadoopUtil.get.newConfiguration] is used.

If a SparkConf is provided it is used to build the configuration as described. Otherwise, the default `Configuration` object is returned.

If `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` are both available, the following settings are set for the Hadoop configuration:

* `fs.s3.awsAccessKeyId`, `fs.s3n.awsAccessKeyId`, `fs.s3a.access.key` are set to the value of `AWS_ACCESS_KEY_ID`
* `fs.s3.awsSecretAccessKey`, `fs.s3n.awsSecretAccessKey`, and `fs.s3a.secret.key` are set to the value of `AWS_SECRET_ACCESS_KEY`

Every `spark.hadoop.` setting becomes a setting of the configuration with the prefix `spark.hadoop.` removed for the key.

The value of `spark.buffer.size` (default: `65536`) is used as the value of `io.file.buffer.size`.

== [[listenerBus]] `listenerBus` -- `LiveListenerBus` Event Bus

`listenerBus` is a scheduler:LiveListenerBus.md[] object that acts as a mechanism to announce events to other services on the spark-driver.md[driver].

`LiveListenerBus` is created and started when `SparkContext` is created and, since it is a single-JVM event bus, is exclusively used on the driver.

== [[startTime]] Time when SparkContext was Created -- `startTime` Property

[source, scala]
----
startTime: Long
----

`startTime` is the time in milliseconds when <<creating-instance, SparkContext was created>>.

[source, scala]
----
scala> sc.startTime
res0: Long = 1464425605653
----

== [[cancelJobGroup]] Cancelling Job Group -- `cancelJobGroup` Method

[source, scala]
----
cancelJobGroup(groupId: String)
----

`cancelJobGroup` requests `DAGScheduler` scheduler:DAGScheduler.md#cancelJobGroup[to cancel a group of active Spark jobs].

NOTE: `cancelJobGroup` is used exclusively when `SparkExecuteStatementOperation` does `cancel`.

== [[cancelAllJobs]] Cancelling All Running and Scheduled Jobs -- `cancelAllJobs` Method

CAUTION: FIXME

NOTE: `cancelAllJobs` is used when spark-shell.md[spark-shell] is terminated (e.g. using Ctrl+C, so it can in turn terminate all active Spark jobs) or `SparkSQLCLIDriver` is terminated.

== [[cleaner]] ContextCleaner

[source, scala]
----
cleaner: Option[ContextCleaner]
----

SparkContext may have a core:ContextCleaner.md[ContextCleaner] defined.

`ContextCleaner` is created when `SparkContext` is created with configuration-properties.md#spark.cleaner.referenceTracking[spark.cleaner.referenceTracking] configuration property enabled.

== [[persistRDD]] Registering RDD in persistentRdds Internal Registry -- `persistRDD` Internal Method

[source, scala]
----
persistRDD(rdd: RDD[_]): Unit
----

`persistRDD` registers `rdd` in <<persistentRdds, persistentRdds>> internal registry.

NOTE: `persistRDD` is used exclusively when `RDD` is rdd:index.md#persist-internal[persisted or locally checkpointed].

== [[getRDDStorageInfo]] Getting Storage Status of Cached RDDs (as RDDInfos) -- `getRDDStorageInfo` Methods

[source, scala]
----
getRDDStorageInfo: Array[RDDInfo] // <1>
getRDDStorageInfo(filter: RDD[_] => Boolean): Array[RDDInfo]  // <2>
----
<1> Part of Spark's Developer API that uses <2> filtering no RDDs

`getRDDStorageInfo` takes all the RDDs (from <<persistentRdds, persistentRdds>> registry) that match `filter` and creates a collection of storage:RDDInfo.md[RDDInfo] instances.

`getRDDStorageInfo`...FIXME

In the end, `getRDDStorageInfo` gives only the RDD that are cached (i.e. the sum of memory and disk sizes as well as the number of partitions cached are greater than `0`).

`getRDDStorageInfo` is used when"

* `RDD` is requested for [RDD lineage graph](rdd/lineage.md#toDebugString)

== [[statusStore]] Accessing AppStatusStore

[source, scala]
----
statusStore: AppStatusStore
----

statusStore gives the current core:AppStatusStore.md[].

statusStore is used when:

* SparkContext is requested to <<getRDDStorageInfo, getRDDStorageInfo>>

* `ConsoleProgressBar` is requested to [refresh](ConsoleProgressBar.md#refresh)

* SharedState (Spark SQL) is requested for a SQLAppStatusStore

== [[uiWebUrl]] Requesting URL of web UI -- `uiWebUrl` Method

[source, scala]
----
uiWebUrl: Option[String]
----

`uiWebUrl` requests the `SparkUI` for [webUrl](webui/WebUI.md#webUrl).

== [[environment-variables]] Environment Variables

.Environment Variables
[cols="1,1,2",options="header",width="100%"]
|===
| Environment Variable
| Default Value
| Description

| [[SPARK_EXECUTOR_MEMORY]] `SPARK_EXECUTOR_MEMORY`
| `1024`
| Amount of memory to allocate for a Spark executor in  MB.

See executor:Executor.md#memory[Executor Memory].

| [[SPARK_USER]] `SPARK_USER`
|
| The user who is running SparkContext. Available later as <<sparkUser, sparkUser>>.
|===

== [[addJar-internals]] `addJar` Method

[source, scala]
----
addJar(path: String): Unit
----

`addJar`...FIXME

NOTE: `addJar` is used when...FIXME

== [[runApproximateJob]] Running Approximate Job

[source, scala]
----
runApproximateJob[T, U, R](
  rdd: RDD[T],
  func: (TaskContext, Iterator[T]) => U,
  evaluator: ApproximateEvaluator[U, R],
  timeout: Long): PartialResult[R]
----

runApproximateJob...FIXME

runApproximateJob is used when:

* DoubleRDDFunctions is requested to meanApprox and sumApprox

* RDD is requested to countApprox and countByValueApprox

== [[killTaskAttempt]] Killing Task

[source, scala]
----
killTaskAttempt(
  taskId: Long,
  interruptThread: Boolean = true,
  reason: String = "killed via SparkContext.killTaskAttempt"): Boolean
----

killTaskAttempt requests the <<dagScheduler, DAGScheduler>> to scheduler:DAGScheduler.md#killTaskAttempt[kill a task].

== [[checkpointFile]] checkpointFile Internal Method

[source, scala]
----
checkpointFile[T: ClassTag](
  path: String): RDD[T]
----

checkpointFile...FIXME

== [[logging]] Logging

Enable `ALL` logging level for `org.apache.spark.SparkContext` logger to see what happens inside.

Add the following line to `conf/log4j.properties`:

[source,plaintext]
----
log4j.logger.org.apache.spark.SparkContext=ALL
----

Refer to spark-logging.md[Logging].

== [[internal-properties]] Internal Properties

=== [[persistentRdds]] persistentRdds Lookup Table

Lookup table of persistent/cached RDDs per their ids.

Used when SparkContext is requested to:

* <<persistRDD, persistRDD>>
* <<getRDDStorageInfo, getRDDStorageInfo>>
* <<getPersistentRDDs, getPersistentRDDs>>
* <<unpersistRDD, unpersistRDD>>

## <span id="createSparkEnv"> Creating SparkEnv for Driver

```scala
createSparkEnv(
  conf: SparkConf,
  isLocal: Boolean,
  listenerBus: LiveListenerBus): SparkEnv
```

`createSparkEnv` uses the `SparkEnv` utility to [create a SparkEnv for the driver](SparkEnv.md#createDriverEnv) (with the arguments and [numDriverCores](#numDriverCores)).

### <span id="numDriverCores"> numDriverCores

```scala
numDriverCores(
  master: String,
  conf: SparkConf): Int
```

`numDriverCores`...FIXME
-->

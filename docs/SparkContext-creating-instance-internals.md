# SparkContext 创建内幕 { #inside-creating-sparkcontext }

本文介绍[创建](SparkContext.md#creating-instance)新的 `SparkContext` 时，内部会发生什么。

```text
import org.apache.spark.{SparkConf, SparkContext}

// 1. Create Spark configuration
val conf = new SparkConf()
  .setAppName("SparkMe Application")
  .setMaster("local[*]")

// 2. Create Spark context
val sc = new SparkContext(conf)
```

## <span id="creationSite"> creationSite { #creationsite }

```scala
creationSite: CallSite
```

`SparkContext` 确定 **调用点**。

## <span id="assertOnDriver"> assertOnDriver { #assertondriver }

`SparkContext`……FIXME

## <span id="markPartiallyConstructed"> markPartiallyConstructed { #markpartiallyconstructed }

`SparkContext`……FIXME

## <span id="startTime"> startTime { #starttime }

```scala
startTime: Long
```

`SparkContext` 记录当前时间（毫秒）。

## <span id="stopped"> stopped { #stopped }

```scala
stopped: AtomicBoolean
```

`SparkContext` 把 `stopped` 标志初始化为 `false`。

## <span id="spark-version"> 输出 Spark 版本 { #printing-out-spark-version }

`SparkContext` 会记录如下 INFO 日志：

```text
Running Spark version [SPARK_VERSION]
```

## <span id="sparkUser"> sparkUser { #sparkuser }

```scala
sparkUser: String
```

`SparkContext` 确定 **Spark 用户**。

## <span id="_conf"> SparkConf { #sparkconf }

```scala
_conf: SparkConf
```

`SparkContext` 克隆 [SparkConf](#config)，并调用它的 [validateSettings](SparkConf.md#validateSettings)。

## <span id="spark.master"> 强制检查必需的配置属性 { #enforcing-mandatory-configuration-properties }

`SparkContext` 断言 [SparkConf](#config) 中定义了 [spark.master](configuration-properties.md#spark.master) 和 [spark.app.name](configuration-properties.md#spark.app.name)。

```text
A master URL must be set in your configuration
```

```text
An application name must be set in your configuration
```

## <span id="_driverLogger"> DriverLogger { #driverlogger }

```scala
_driverLogger: Option[DriverLogger]
```

`SparkContext` 创建一个 `DriverLogger`。

## <span id="ResourceInformation"> ResourceInformation { #resourceinformation }

```scala
_resources: Map[String, ResourceInformation]
```

`SparkContext` 使用配置属性 [spark.driver.resourcesFile](configuration-properties.md#spark.driver.resourcesFile) 发现 driver 资源，并记录如下 INFO 日志：

```text
==============================================================
Resources for [componentName]:
[resources]
==============================================================
```

## 已提交的应用程序 { #submitted-application }

`SparkContext` 会记录如下 INFO 日志（其中包含配置属性 [spark.app.name](configuration-properties.md#spark.app.name) 的值）：

```text
Submitted application: [appName]
```

## Spark on YARN 与 spark.yarn.app.id { #spark-on-yarn-and-sparkyarnappid }

对于 cluster 部署模式下的 Spark on YARN，`SparkContext` 会检查是否定义了配置属性 `spark.yarn.app.id`。如果没有定义，会抛出 `SparkException`。

```text
Detected yarn cluster mode, but isn't running on a cluster. Deployment to YARN is not supported directly by SparkContext. Please use spark-submit.
```

## 显示 Spark 配置 { #displaying-spark-configuration }

启用配置属性 [spark.logConf](configuration-properties.md#spark.logConf) 时，`SparkContext` 会记录如下 INFO 日志：

```text
Spark configuration:
[conf.toDebugString]
```

!!! note
    初始化刚开始时就会调用 `SparkConf.toDebugString`，因此其输出不包含此后配置的其他设置。`SparkContext` 初始化完成后，请使用 `SparkContext.getConf.toDebugString`。

## 设置配置属性 { #setting-configuration-properties }

* 把 [spark.driver.host](configuration-properties.md#spark.driver.host) 设为该属性的当前值（以覆盖默认值）
* 如果尚未定义，把 [spark.driver.port](configuration-properties.md#spark.driver.port) 设为 `0`
* 把 [spark.executor.id](configuration-properties.md#spark.executor.id) 设为 `driver`

## <span id="_jars"> 用户定义的 Jar 文件 { #user-defined-jar-files }

```scala
_jars: Seq[String]
```

`SparkContext` 把 `_jars` 设为配置属性 [spark.jars](configuration-properties.md#spark.jars) 的值。

## <span id="_files"> 用户定义的文件 { #user-defined-files }

```scala
_files: Seq[String]
```

`SparkContext` 把 `_files` 设为配置属性 [spark.files](configuration-properties.md#spark.files) 的值。

## <span id="_eventLogDir"><span id="spark.eventLog.dir"> spark.eventLog.dir { #sparkeventlogdir }

```scala
_eventLogDir: Option[URI]
```

如果启用了 spark-history-server:EventLoggingListener.md[事件日志]，即 EventLoggingListener.md#spark_eventLog_enabled[spark.eventLog.enabled] 标志为 `true`，内部字段 `_eventLogDir` 会设为 EventLoggingListener.md#spark_eventLog_dir[spark.eventLog.dir] 设置的值，或默认值 `/tmp/spark-events`。

## <span id="_eventLogCodec"><span id="spark.eventLog.compress"> spark.eventLog.compress { #sparkeventlogcompress }

```scala
_eventLogCodec: Option[String]
```

此外，如果启用了 spark-history-server:EventLoggingListener.md#spark_eventLog_compress[spark.eventLog.compress]（默认不启用），会把 `CompressionCodec` 的短名称赋给 `_eventLogCodec`。对应的配置键是 [spark.io.compression.codec](broadcast-variables/BroadcastManager.md#spark_io_compression_codec)（默认：`lz4`）。

## <span id="_listenerBus"> 创建 LiveListenerBus { #creating-livelistenerbus }

```scala
_listenerBus: LiveListenerBus
```

`SparkContext` 创建一个 [LiveListenerBus](scheduler/LiveListenerBus.md)。

## <span id="_statusStore"><span id="appStatusSource"> 创建 AppStatusStore（及 AppStatusSource） { #creating-appstatusstore-and-appstatussource }

```scala
_statusStore: AppStatusStore
```

`SparkContext` [创建一个内存存储](status/AppStatusStore.md#createLiveStore)（如果[启用](metrics/configuration-properties.md#spark.metrics.appStatusSource.enabled)了 [AppStatusSource](status/AppStatusSource.md#createSource)，则在创建时传入该可选参数），并请求 [LiveListenerBus](#listenerBus) 把 [AppStatusListener](status/AppStatusStore.md#listener) 注册到[状态队列](scheduler/LiveListenerBus.md#addToStatusQueue)。

`AppStatusStore` 可以通过 `SparkContext` 的 [statusStore](SparkContext.md#statusStore) 属性访问。

## <span id="_env"> 创建 SparkEnv { #creating-sparkenv }

```scala
_env: SparkEnv
```

`SparkContext` 创建一个 [SparkEnv](#createSparkEnv)，并请求 `SparkEnv` [把该实例用作默认 SparkEnv](SparkEnv.md#set)。

## <span id="spark.repl.class.uri"><span id="spark.repl.class.outputDir"> spark.repl.class.uri { #sparkreplclassuri }

定义了配置属性 [spark.repl.class.outputDir](configuration-properties.md#spark.repl.class.outputDir) 时，`SparkContext` 把配置属性 [spark.repl.class.uri](configuration-properties.md#spark.repl.class.uri) 设为……FIXME

## <span id="_statusTracker"> 创建 SparkStatusTracker { #creating-sparkstatustracker }

```scala
_statusTracker: SparkStatusTracker
```

`SparkContext` 使用自身和 [AppStatusStore](#_statusStore) 创建一个 [SparkStatusTracker](SparkStatusTracker.md)。

## <span id="_progressBar"> 创建 ConsoleProgressBar { #creating-consoleprogressbar }

```scala
_progressBar: Option[ConsoleProgressBar]
```

只有启用了配置属性 [spark.ui.showConsoleProgress](configuration-properties.md#spark.ui.showConsoleProgress) 时，`SparkContext` 才会创建 [ConsoleProgressBar](ConsoleProgressBar.md)。

## <span id="_ui"><span id="ui"> 创建 SparkUI { #creating-sparkui }

```scala
_ui: Option[SparkUI]
```

只有启用了配置属性 [spark.ui.enabled](webui/configuration-properties.md#spark.ui.enabled) 时，`SparkContext` 才会创建 [SparkUI](webui/SparkUI.md#create)。

`SparkContext` 调用 `SparkUI` 的 [bind](webui/SparkUI.md#bind)。

## <span id="_hadoopConfiguration"> Hadoop 配置 { #hadoop-configuration }

```scala
_hadoopConfiguration: Configuration
```

`SparkContext` 创建一个新的 Hadoop `Configuration`。

## <span id="jars"> 添加用户定义的 Jar 文件 { #adding-user-defined-jar-files }

如果通过 `SparkContext` 构造函数传入了 jar，会使用 `addJar` 添加它们。

## <span id="files"><span id="addFile"> 添加用户定义的文件 { #adding-user-defined-files }

`SparkContext` [添加](SparkContext.md#addFile)配置属性 [spark.files](configuration-properties.md#spark.files) 中的文件。

## <span id="_executorMemory"> _executorMemory { #_executormemory }

```scala
_executorMemory: Int
```

`SparkContext` 确定为每个 executor 分配的内存量。该内存量取自配置项 executor:Executor.md#spark.executor.memory[spark.executor.memory] 或环境变量 SparkContext.md#environment-variables[SPARK_EXECUTOR_MEMORY]（也可以是已弃用的 `SPARK_MEM`），默认值为 `1024`。

`_executorMemory` 之后可以通过 `sc.executorMemory` 访问。LOCAL_CLUSTER_REGEX、`SparkDeploySchedulerBackend`、MesosSchedulerBackend 和 CoarseMesosSchedulerBackend 都会使用它，它还用于设置 `executorEnvs("SPARK_EXECUTOR_MEMORY")`。

## <span id="SPARK_PREPEND_CLASSES"> 环境变量 SPARK_PREPEND_CLASSES { #spark_prepend_classes-environment-variable }

环境变量 `SPARK_PREPEND_CLASSES` 的值会包含在 `executorEnvs` 中。

## 仅适用于 Mesos SchedulerBackend { #for-mesos-schedulerbackend-only }

Mesos 调度后端的配置会包含在 `executorEnvs` 中，即 SparkContext.md#environment-variables[SPARK_EXECUTOR_MEMORY]、`_conf.getExecutorEnv` 和 `SPARK_USER`。

## <span id="_shuffleDriverComponents"> ShuffleDriverComponents { #shuffledrivercomponents }

```scala
_shuffleDriverComponents: ShuffleDriverComponents
```

`SparkContext`……FIXME

## <span id="_heartbeatReceiver"> 注册 HeartbeatReceiver { #registering-heartbeatreceiver }

`SparkContext` 注册 [HeartbeatReceiver RPC 端点](HeartbeatReceiver.md)。

## <span id="_plugins"><span id="PluginContainer"> PluginContainer { #plugincontainer }

```scala
_plugins: Option[PluginContainer]
```

`SparkContext` 使用自身和 [_resources](#_resources) 创建一个 [PluginContainer](plugins/PluginContainer.md)。

## <span id="createTaskScheduler"> 创建 SchedulerBackend 和 TaskScheduler { #creating-schedulerbackend-and-taskscheduler }

请求 `SparkContext` 对象根据给定的 master URL SparkContext.md#createTaskScheduler[创建 SchedulerBackend 和 TaskScheduler]，结果分别保存为内部的 `_schedulerBackend` 和 `_taskScheduler`。

scheduler:DAGScheduler.md#creating-instance[创建 DAGScheduler]（保存为 `_dagScheduler`）。

## <span id="TaskSchedulerIsSet"> 阻塞式发送 TaskSchedulerIsSet { #sending-blocking-taskschedulerisset }

`SparkContext` 以阻塞方式[向 HeartbeatReceiver RPC 端点发送 `TaskSchedulerIsSet` 消息](HeartbeatReceiver.md#TaskSchedulerIsSet)，告知该端点 `TaskScheduler` 现已可用。

## <span id="_executorMetricsSource"> ExecutorMetricsSource { #executormetricssource }

启用 [spark.metrics.executorMetricsSource.enabled](metrics/configuration-properties.md#spark.metrics.executorMetricsSource.enabled) 时，`SparkContext` 会创建一个 [ExecutorMetricsSource](executor/ExecutorMetricsSource.md)。

## <span id="_heartbeater"> Heartbeater { #heartbeater }

`SparkContext` 创建一个 `Heartbeater` 并启动它。

## <span id="taskScheduler-start"> 启动 TaskScheduler { #starting-taskscheduler }

`SparkContext` 调用 [TaskScheduler](#_taskScheduler) 的 [start](scheduler/TaskScheduler.md#start)。

## <span id="_applicationId"><span id="_applicationAttemptId"> 设置 Spark 应用程序及执行尝试的 ID { #setting-spark-applications-and-execution-attempts-ids }

`SparkContext` 使用 scheduler:TaskScheduler.md#contract[TaskScheduler 契约]中的 `applicationId` 和 `applicationAttemptId` 方法，设置内部字段 `_applicationId` 和 `_applicationAttemptId`。

NOTE: `SparkContext` 从 `TaskScheduler` 获取 scheduler:TaskScheduler.md#applicationId[Spark 应用程序的唯一标识符]（目前只有 scheduler:TaskSchedulerImpl.md#applicationId[TaskSchedulerImpl] 实现了获取该标识符的方法，具体做法是从 `SchedulerBackend` scheduler:SchedulerBackend.md#applicationId[获取该标识符])。

NOTE: Spark 应用程序的唯一标识符用于初始化 spark-webui-SparkUI.md#setAppId[SparkUI] 和 storage:BlockManager.md#initialize[BlockManager]。

NOTE: 从 `SparkContext` 获取 SparkContext.md#applicationAttemptId[Spark 应用程序执行尝试的唯一标识符]时，以及 spark-history-server:EventLoggingListener.md#creating-instance[创建] `EventLoggingListener` 时，会使用 `_applicationAttemptId`。

## <span id="spark.app.id"> 在 SparkConf 中设置 Spark 属性 spark.app.id { #setting-sparkappid-spark-property-in-sparkconf }

`SparkContext` 把属性 SparkConf.md#spark.app.id[spark.app.id] 设为 <<_applicationId, Spark 应用程序的唯一标识符>>，如果启用了 SparkUI，还会 spark-webui-SparkUI.md#setAppId[把它传给 `SparkUI`]。

## <span id="spark.ui.proxyBase"> spark.ui.proxyBase { #sparkuiproxybase }

## 初始化 SparkUI { #initializing-sparkui }

如果定义了 [SparkUI](#_ui)，`SparkContext` 会用 [_applicationId](#_applicationId) 调用它的 [setAppId](webui/SparkUI.md#setAppId)。

## 初始化 BlockManager { #initializing-blockmanager }

使用 `_applicationId` storage:BlockManager.md#initialize[初始化 driver 的 BlockManager]。

## <span id="metricsSystem"> 启动 MetricsSystem { #starting-metricssystem }

`SparkContext` 以配置属性 [spark.metrics.staticSources.enabled](metrics/configuration-properties.md#spark.metrics.staticSources.enabled) 的值调用 `MetricsSystem` 的 [start](metrics/MetricsSystem.md#start)。

!!! NOTE
    `SparkContext` 在<<spark.app.id, 设置 Spark 属性 spark.app.id>>之后才启动 `MetricsSystem`，因为 `MetricsSystem` 要用它[为指标源构建唯一标识符](metrics/MetricsSystem.md#buildRegistryName)。

## <span id="attach-handlers"> 把 Servlet 处理器挂载到 Web UI { #attaching-servlet-handlers-to-web-ui }

`SparkContext` 从 `MetricsSystem` 获取 [Servlet 处理器](metrics/MetricsSystem.md#getServletHandlers)，并请求 [SparkUI](#_ui) [挂载它们](webui/WebUI.md#attachHandler)。

## <span id="_eventLogger"> 启动 EventLoggingListener（启用事件日志时） { #starting-eventlogginglistener-with-event-log-enabled }

```scala
_eventLogger: Option[EventLoggingListener]
```

启用配置属性 [spark.eventLog.enabled](history-server/configuration-properties.md#spark.eventLog.enabled) 时，`SparkContext` 会创建一个 [EventLoggingListener](history-server/EventLoggingListener.md)，并调用它的 [start](history-server/EventLoggingListener.md#start)。

`SparkContext` 请求 [LiveListenerBus](#listenerBus) 把 `EventLoggingListener` [添加](scheduler/LiveListenerBus.md#addToEventLogQueue)到事件队列 `eventLog`。

禁用 `spark.eventLog.enabled` 时，`_eventLogger` 为 `None`（未定义）。

## <span id="_cleaner"><span id="ContextCleaner"> ContextCleaner { #contextcleaner }

```scala
_cleaner: Option[ContextCleaner]
```

启用配置属性 [spark.cleaner.referenceTracking](configuration-properties.md#spark.cleaner.referenceTracking) 时，`SparkContext` 会使用自身和 [_shuffleDriverComponents](#_shuffleDriverComponents) 创建一个 [ContextCleaner](core/ContextCleaner.md)。

`SparkContext` 调用 `ContextCleaner` 的 [start](core/ContextCleaner.md#start)

## <span id="ExecutorAllocationManager"><span id="_executorAllocationManager"> ExecutorAllocationManager { #executorallocationmanager }

```scala
_executorAllocationManager: Option[ExecutorAllocationManager]
```

`SparkContext` 初始化内部字段 `_executorAllocationManager`。

满足以下条件时，`SparkContext` 会创建 [ExecutorAllocationManager](dynamic-allocation/ExecutorAllocationManager.md)：

* 启用了 [Executor 动态分配](dynamic-allocation/index.md)（取决于配置属性 [spark.dynamicAllocation.enabled](Utils.md#isDynamicAllocationEnabled) 和 master URL）

* [SchedulerBackend](SparkContext.md#schedulerBackend) 是一个 [ExecutorAllocationClient](dynamic-allocation/ExecutorAllocationClient.md)

随后调用 `ExecutorAllocationManager` 的 [start](dynamic-allocation/ExecutorAllocationManager.md#start)。

## 注册用户定义的 SparkListener { #registering-user-defined-sparklisteners }

`SparkContext` [注册用户定义的监听器，并开始向这些监听器投递 `SparkListenerEvent` 事件](#setupAndStartListenerBus)。

## <span id="postEnvironmentUpdate"> postEnvironmentUpdate { #postenvironmentupdate }

调用 `postEnvironmentUpdate`，在 scheduler:LiveListenerBus.md[] 上发布 SparkListener.md#SparkListenerEnvironmentUpdate[SparkListenerEnvironmentUpdate] 消息，其中包含任务调度器的调度模式、已添加的 jar 包及其他文件的路径以及其他环境细节。

## <span id="postApplicationStart"> postApplicationStart { #postapplicationstart }

通过内部方法 `postApplicationStart` 向 scheduler:LiveListenerBus.md[] 发布 SparkListener.md#SparkListenerApplicationStart[SparkListenerApplicationStart] 消息。

## <span id="postStartHook"> postStartHook { #poststarthook }

scheduler:TaskScheduler.md#postStartHook[通知 `TaskScheduler`：`SparkContext` 已基本完成初始化]。

NOTE: scheduler:TaskScheduler.md#postStartHook[TaskScheduler.postStartHook] 默认什么也不做，但自定义实现会提供更高级的功能，例如 `TaskSchedulerImpl` 会 scheduler:TaskSchedulerImpl.md#postStartHook[阻塞当前线程，直到 `SchedulerBackend` 就绪]。对于 `cluster` 部署模式下的 Spark on YARN，还有 `YarnClusterScheduler`。

## 注册指标源 { #registering-metrics-sources }

`SparkContext` 请求 `MetricsSystem` 为以下服务[注册指标源](metrics/MetricsSystem.md#registerSource)：

* [DAGScheduler](scheduler/DAGScheduler.md#metricsSource)
* [BlockManager](storage/BlockManagerSource.md)
* [ExecutorAllocationManager](dynamic-allocation/ExecutorAllocationManager.md#executorAllocationManagerSource)

## <span id="addShutdownHook"> 添加关闭钩子 { #adding-shutdown-hook }

`SparkContext` 调用 `ShutdownHookManager.addShutdownHook()` 添加一个关闭钩子。

`SparkContext` 会记录如下 DEBUG 日志：

```text
Adding shutdown hook
```

CAUTION: FIXME ShutdownHookManager.addShutdownHook()

任何非致命异常都会导致 SparkContext 实例终止。

CAUTION: FIXME `NonFatal` 在 Scala 中表示什么？

CAUTION: FIXME 待完成

## <span id="nextShuffleId"><span id="nextRddId"> 初始化内部计数器 nextShuffleId 和 nextRddId { #initializing-nextshuffleid-and-nextrddid-internal-counters }

`nextShuffleId` 和 `nextRddId` 从 `0` 开始。

CAUTION: FIXME `nextShuffleId` 和 `nextRddId` 在哪里使用？

至此，新的 SparkContext 实例已创建完毕，可以投入使用。

## <span id="getClusterManager"> 根据 URL 加载外部集群管理器（getClusterManager 方法） { #loading-external-cluster-manager-for-url-getclustermanager-method }

```scala
getClusterManager(
  url: String): Option[ExternalClusterManager]
```

`getClusterManager` 加载 scheduler:ExternalClusterManager.md#canCreate[能够处理输入 `url`] 的 scheduler:ExternalClusterManager.md[]。

如果有两个或更多外部集群管理器都能处理 `url`，会抛出 `SparkException`：

```text
Multiple Cluster Managers ([serviceLoaders]) registered for the url [url].
```

NOTE: `getClusterManager` 使用 Java 的 [ServiceLoader.load](https://docs.oracle.com/javase/8/docs/api/java/util/ServiceLoader.html#load-java.lang.Class-java.lang.ClassLoader-) 方法。

NOTE: SparkContext.md#createTaskScheduler[为 driver 创建 `SchedulerBackend` 和 `TaskScheduler`] 时，会使用 `getClusterManager` 为 master URL 查找集群管理器。

## <span id="setupAndStartListenerBus"> setupAndStartListenerBus { #setupandstartlistenerbus }

```scala
setupAndStartListenerBus(): Unit
```

`setupAndStartListenerBus` 是一个内部方法，它从当前的 SparkConf.md[SparkConf] 读取配置属性 configuration-properties.md#spark.extraListeners[spark.extraListeners]，用来创建并注册 [SparkListenerInterface](SparkListenerInterface.md) 监听器。

它要求指定的类实现 `SparkListenerInterface` 接口，并具有以下构造函数之一（按此顺序查找）：

* 接受 SparkConf.md[SparkConf] 的单参数构造函数
* 无参构造函数

`setupAndStartListenerBus` scheduler:LiveListenerBus.md#ListenerBus-addListener[注册每个监听器类]。

日志中会出现以下 INFO 消息：

```
INFO Registered listener [className]
```

它会 scheduler:LiveListenerBus.md#start[启动 LiveListenerBus]，并把这一状态记录到内部字段 `_listenerBusStarted` 中。

如果配置属性 configuration-properties.md#spark.extraListeners[spark.extraListeners] 指定的某个类既没有仅接受一个 `SparkConf` 参数的构造函数，也没有无参构造函数，会抛出带有以下消息的 `SparkException`：

```text
[className] did not have a zero-argument constructor or a single-argument constructor that accepts SparkConf. Note: if the class is defined inside of another Scala class, then its constructors may accept an implicit parameter that references the enclosing class; in this case, you must define the listener as a top-level class in order to prevent this extra parameter from breaking Spark's ability to find a valid constructor.
```

注册 [SparkListenerInterface](SparkListenerInterface.md) 监听器时出现任何异常，都会[停止 SparkContext](SparkContext.md#stop)，并抛出带有原始异常消息的 `SparkException`。

```text
Exception when registering SparkListener
```

!!! tip
    为 `org.apache.spark.SparkContext` logger 设置 `INFO` 日志级别，即可看到注册的额外监听器。

    ```text
    Registered listener pl.japila.spark.CustomSparkListener
    ```

# CoarseGrainedExecutorBackend { #coarsegrainedexecutorbackend }

`CoarseGrainedExecutorBackend` 是一种 [ExecutorBackend](ExecutorBackend.md)，负责控制单个 [executor](#executor) 的生命周期。

`CoarseGrainedExecutorBackend` 是一个 `IsolatedThreadSafeRpcEndpoint`，它会在接收[消息](#messages)之前[连接到 driver](#onStart)，并在 [driver 断开连接时关闭](#onDisconnected)。

`CoarseGrainedExecutorBackend` 可以[接收](#receive)以下消息：

* [DecommissionExecutor](#DecommissionExecutor)
* [KillTask](#KillTask)
* [LaunchTask](#LaunchTask)
* [RegisteredExecutor](#RegisteredExecutor)
* [Shutdown](#Shutdown)
* [StopExecutor](#StopExecutor)
* [UpdateDelegationTokens](#UpdateDelegationTokens)

[启动](#main)后，`CoarseGrainedExecutorBackend` 会立即连接到上级的 [CoarseGrainedSchedulerBackend](../scheduler/CoarseGrainedSchedulerBackend.md)，告知对方自己已准备好启动任务。

`CoarseGrainedExecutorBackend` [注册 Executor RPC 端点](#creating-instance)，用于与 driver 上的 [DriverEndpoint](../scheduler/DriverEndpoint.md) 通信。

![CoarseGrainedExecutorBackend 与 driver 的 CoarseGrainedSchedulerBackend 端点通信](../images/executor/CoarseGrainedExecutorBackend.png)

`CoarseGrainedExecutorBackend` 定期向 [driver](#driver) 发送 [executor 状态更新](#statusUpdate)，让 [Spark 调度器](../scheduler/index.md)及时了解可用于任务调度的空闲 CPU 核心数。

![CoarseGrainedExecutorBackend 向 driver 的 CoarseGrainedScheduler 端点发送任务状态更新](../images/executor/CoarseGrainedExecutorBackend-statusUpdate.png)

`CoarseGrainedExecutorBackend`（作为[独立应用程序](#main)）在资源容器中启动。

## 创建实例 { #creating-instance }

创建 `CoarseGrainedExecutorBackend` 需要以下参数：

* <span id="rpcEnv"> [RpcEnv](../rpc/RpcEnv.md)
* <span id="driverUrl"> Driver URL
* <span id="executorId"> Executor ID
* <span id="bindAddress"> 绑定地址（*未使用*）
* <span id="hostname"> 主机名
* <span id="cores"> CPU 核心数
* <span id="env"> [SparkEnv](../SparkEnv.md)
* <span id="resourcesFileOpt"> 资源配置文件
* <span id="resourceProfile"> [ResourceProfile](../stage-level-scheduling/ResourceProfile.md)

!!! note
    [driverUrl](#driverUrl)、[executorId](#executorId)、[hostname](#hostname)、[cores](#cores) 和 [userClassPath](#userClassPath) 对应于 `CoarseGrainedExecutorBackend` 独立应用程序的[命令行参数](#command-line-arguments)。

启动 [CoarseGrainedExecutorBackend](#run) 独立应用程序时会创建 `CoarseGrainedExecutorBackend`。

## Executor { #executor }

`CoarseGrainedExecutorBackend` 管理单个 [Executor](Executor.md) 的生命周期：

* [收到 RegisteredExecutor 消息](#RegisteredExecutor)时[创建](Executor.md#creating-instance) `Executor`
* [收到 Shutdown 消息](#Shutdown)时[停止](Executor.md#stop) `Executor`（在单独的 `CoarseGrainedExecutorBackend-stop-executor` 线程中进行）

`Executor` 用于以下操作：

* [decommissionSelf](#decommissionSelf)
* [启动任务](Executor.md#launchTask)（[收到 LaunchTask 消息](#LaunchTask)时）
* [杀死任务](Executor.md#killTask)（[收到 KillTask 消息](#KillTask)时）
* 在 [statusUpdate](#statusUpdate) 中报告给定任务使用的 CPU 核心数

## 报告任务状态 { #statusUpdate }

??? note "ExecutorBackend"

    ```scala
    statusUpdate(
      taskId: Long,
      state: TaskState,
      data: ByteBuffer): Unit
    ```

    `statusUpdate` 是 [ExecutorBackend](ExecutorBackend.md#statusUpdate) 抽象的一部分。

`statusUpdate`……FIXME

<!---
`statusUpdate` creates a [StatusUpdate](../scheduler/DriverEndpoint.md#StatusUpdate) (with the input `taskId`, `state`, and `data` together with the <<executorId, executor id>>) and sends it to the <<driver, driver>> (if connected already).

.CoarseGrainedExecutorBackend Sending Task Status Updates to Driver's CoarseGrainedScheduler Endpoint
image::CoarseGrainedExecutorBackend-statusUpdate.png[align="center"]
-->

## 启动 { #onStart }

??? note "RpcEndpoint"

    ```scala
    onStart(): Unit
    ```

    `onStart` 是 [RpcEndpoint](../rpc/RpcEndpoint.md#onStart) 抽象的一部分。

启用 [spark.decommission.enabled](../configuration-properties.md#spark.decommission.enabled) 时，`onStart`……FIXME

`onStart` 会记录如下 INFO 日志（其中包含 [driverUrl](#driverUrl)）：

```text
Connecting to driver: [driverUrl]
```

`onStart` 为 `shuffle` 模块[构建传输相关的配置](../network/SparkTransportConf.md#fromSparkConf)。

如果给定了 [resourcesFileOpt](#resourcesFileOpt)，`onStart` 会对它执行 [parseOrFindResources](#parseOrFindResources)，并初始化用于保存 `ResourceInformation` 的内部注册表 [_resources](#_resources)。

`onStart` 以给定的 [driverUrl](#driverUrl) 调用 [asyncSetupEndpointRefByURI](../rpc/RpcEnv.md#asyncSetupEndpointRefByURI)。

如果成功，`onStart` 会初始化内部字段 [driver](#driver)。

`onStart` 通过注册表 [executorBackend](../SparkEnv.md#executorBackend)，让其他 Spark 服务可以访问这个 `CoarseGrainedExecutorBackend`。

`onStart` 以阻塞方式发送 [RegisterExecutor](../scheduler/CoarseGrainedSchedulerBackend.md#RegisterExecutor) 消息。如果成功，`onStart` 会向自身发送一条 [RegisteredExecutor](#RegisteredExecutor) 消息。

如果任何一步失败，`onStart` 都会[终止该 CoarseGrainedExecutorBackend](#exitExecutor)，不通知 driver。错误码为 `1`，原因为：

```text
Cannot register with driver: [driverUrl]
```

## 消息 { #messages }

### DecommissionExecutor { #DecommissionExecutor }

调用 `CoarseGrainedSchedulerBackend` 的 [decommissionExecutors](../scheduler/CoarseGrainedSchedulerBackend.md#decommissionExecutors) 时会发出 `DecommissionExecutor`。

[收到](#receive)该消息时，`CoarseGrainedExecutorBackend` 执行 [decommissionSelf](#decommissionSelf)。

### RegisteredExecutor { #RegisteredExecutor }

[收到](#receive)该消息时，`CoarseGrainedExecutorBackend` 会记录如下 INFO 日志：

```text
Successfully registered with driver
```

`CoarseGrainedExecutorBackend`（使用给定的 [executorId](#executorId) 和 [hostname](#hostname)）初始化它管理的唯一 [Executor](#executor)，并向 [driver](#driver) 回送一条 [LaunchedExecutor](#LaunchedExecutor) 消息。

---

`CoarseGrainedSchedulerBackend` 成功完成 [onStart](#onStart)（并向 driver 注册）后，会发出 `RegisteredExecutor`。

## 日志 { #logging }

为 `org.apache.spark.executor.CoarseGrainedExecutorBackend` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.CoarseGrainedExecutorBackend.name = org.apache.spark.executor.CoarseGrainedExecutorBackend
logger.CoarseGrainedExecutorBackend.level = all
```

参见[日志](../spark-logging.md)。

<!---
## Review Me

[[messages]]
.CoarseGrainedExecutorBackend's RPC Messages
[width="100%",cols="1,2",options="header"]
|===
| Message
| Description

| <<KillTask, KillTask>>
|

| <<LaunchTask, LaunchTask>>
| Forwards launch task requests from the driver to the single managed coarse-grained <<executor, executor>>.

| <<RegisterExecutorFailed, RegisterExecutorFailed>>
|

| <<StopExecutor, StopExecutor>>
|

| <<Shutdown, Shutdown>>
|

|===

== [[LaunchTask]] Forwarding Launch Task Request to Executor (from Driver) -- `LaunchTask` Message Handler

[source, scala]
----
LaunchTask(data: SerializableBuffer) extends CoarseGrainedClusterMessage
----

NOTE: CoarseGrainedExecutorBackend acts as a proxy between the driver and the managed single <<executor, executor>> and merely re-packages `LaunchTask` payload (as serialized `data`) to pass it along for execution.

`LaunchTask` first [decodes `TaskDescription` from `data`](../scheduler/TaskDescription.md#decode). You should see the following INFO message in the logs:

```
INFO CoarseGrainedExecutorBackend: Got assigned task [id]
```

`LaunchTask` then executor:Executor.md#launchTask[launches the task on the executor] (passing itself as the owning executor:ExecutorBackend.md[] and decoded [TaskDescription](../scheduler/TaskDescription.md)).

If <<executor, executor>> is not available, `LaunchTask` <<exitExecutor, terminates CoarseGrainedExecutorBackend>> with the error code `1` and `ExecutorLossReason` with the following message:

```text
Received LaunchTask command but executor was null
```

NOTE: `LaunchTask` is sent when `CoarseGrainedSchedulerBackend` is requested to [launch tasks](../scheduler/DriverEndpoint.md#launchTasks) (one `LaunchTask` per task).

== [[driverURL]] Driver's URL

The driver's URL is of the format `spark://[RpcEndpoint name]@[hostname]:[port]`, e.g. `spark://CoarseGrainedScheduler@192.168.1.6:64859`.

== [[main]] Launching CoarseGrainedExecutorBackend Standalone Application (in Resource Container)

CoarseGrainedExecutorBackend is a standalone application (i.e. comes with main entry method) that parses <<command-line-arguments, command-line arguments>> and <<run, runs CoarseGrainedExecutorBackend's Executor RPC endpoint>> to communicate with the driver.

[[command-line-arguments]]
.CoarseGrainedExecutorBackend Command-Line Arguments
[cols="1,^1,2",options="header",width="100%"]
|===
| Argument
| Required?
| Description

| [[driver-url]] `--driver-url`
| yes
| Driver's URL. See <<driverURL, driver's URL>>

| [[executor-id]] `--executor-id`
| yes
| Executor id

| [[hostname]] `--hostname`
| yes
| Host name

| [[cores]] `--cores`
| yes
| Number of cores (that must be greater than `0`).

| [[app-id]] `--app-id`
| yes
| Application id

| [[worker-url]] `--worker-url`
| no
| Worker's URL, e.g. `spark://Worker@192.168.1.6:64557`

NOTE: `--worker-url` is only used in spark-standalone-StandaloneSchedulerBackend.md[Spark Standalone] to enforce fate-sharing with the worker.

| [[user-class-path]] `--user-class-path`
| no
| User-defined class path entry which can be an URL or path to a resource (often a jar file) to be added to CLASSPATH; can be specified multiple times.

|===

When executed with unrecognized command-line arguments or required arguments are missing, main shows the usage help and exits (with exit status `1`).

[source]
----
$ ./bin/spark-class org.apache.spark.executor.CoarseGrainedExecutorBackend

Usage: CoarseGrainedExecutorBackend [options]

 Options are:
   --driver-url <driverUrl>
   --executor-id <executorId>
   --hostname <hostname>
   --cores <cores>
   --app-id <appid>
   --worker-url <workerUrl>
   --user-class-path <url>
----

main is used when:

* (Spark Standalone) StandaloneSchedulerBackend is requested to spark-standalone:StandaloneSchedulerBackend.md#start[start]

* (Spark on YARN) ExecutorRunnable is requested to spark-on-yarn:spark-yarn-ExecutorRunnable.md#run[start] (in a YARN resource container).

* (Spark on Mesos) MesosCoarseGrainedSchedulerBackend is requested to spark-on-mesos:spark-mesos-MesosCoarseGrainedSchedulerBackend.md#createCommand[launch Spark executors]

== [[run]] Starting CoarseGrainedExecutorBackend

[source, scala]
----
run(
  driverUrl: String,
  executorId: String,
  hostname: String,
  cores: Int,
  appId: String,
  workerUrl: Option[String],
  userClassPath: scala.Seq[URL]): Unit
----

When executed, `run` executes `Utils.initDaemon(log)`.

CAUTION: FIXME What does `initDaemon` do?

NOTE: `run` spark-SparkHadoopUtil.md#runAsSparkUser[runs itself with a Hadoop `UserGroupInformation`] (as a thread local variable distributed to child threads for authenticating HDFS and YARN calls).

NOTE: `run` expects a clear `hostname` with no `:` included (for a port perhaps).

[[run-driverPropsFetcher]]
`run` uses executor:Executor.md#spark_executor_port[spark.executor.port] Spark property (or `0` if not set) for the port to rpc:index.md#create[create a `RpcEnv`] called *driverPropsFetcher* (together with the input `hostname` and `clientMode` enabled).

`run` rpc:index.md#setupEndpointRefByURI[resolves `RpcEndpointRef` for the input `driverUrl`] and requests `SparkAppConfig` (by posting a blocking `RetrieveSparkAppConfig`).

IMPORTANT: This is the first moment when CoarseGrainedExecutorBackend initiates communication with the driver available at `driverUrl` through `RpcEnv`.

`run` uses `SparkAppConfig` to get the driver's `sparkProperties` and adds SparkConf.md#spark.app.id[spark.app.id] Spark property with the value of the input `appId`.

`run` rpc:index.md#shutdown[shuts `driverPropsFetcher` RPC Endpoint down].

`run` creates a SparkConf.md[SparkConf] using the Spark properties fetched from the driver, i.e. with the SparkConf.md#isExecutorStartupConf[executor-related Spark settings] if they SparkConf.md#setIfMissing[were missing] and the SparkConf.md#set[rest unconditionally].

If yarn/spark-yarn-settings.md#spark.yarn.credentials.file[spark.yarn.credentials.file] Spark property is defined in `SparkConf`, you should see the following INFO message in the logs:

```
INFO Will periodically update credentials from: [spark.yarn.credentials.file]
```

`run` spark-SparkHadoopUtil.md#startCredentialUpdater[requests the current `SparkHadoopUtil` to start start the credential updater].

NOTE: `run` uses spark-SparkHadoopUtil.md#get[SparkHadoopUtil.get] to access the current `SparkHadoopUtil`.

`run` core:SparkEnv.md#createExecutorEnv[creates `SparkEnv` for executors] (with the input `executorId`, `hostname` and `cores`, and `isLocal` disabled).

IMPORTANT: This is the moment when `SparkEnv` gets created with all the executor services.

`run` rpc:index.md#setupEndpoint[sets up an RPC endpoint] with the name *Executor* and <<creating-instance, CoarseGrainedExecutorBackend>> as the endpoint.

(only in Spark Standalone) If the optional input `workerUrl` was defined, `run` sets up an RPC endpoint with the name *WorkerWatcher* and `WorkerWatcher` RPC endpoint.

[NOTE]
====
The optional input `workerUrl` is defined only when <<worker-url, `--worker-url` command-line argument>> was used to <<main, launch CoarseGrainedExecutorBackend standalone application>>.

`--worker-url` is only used in spark-standalone-StandaloneSchedulerBackend.md[Spark Standalone].
====

``run``'s main thread is blocked until rpc:index.md#awaitTermination[`RpcEnv` terminates] and only the RPC endpoints process RPC messages.

Once `RpcEnv` has terminated, `run` spark-SparkHadoopUtil.md#stopCredentialUpdater[stops the credential updater].

CAUTION: FIXME Think of the place for `Utils.initDaemon`, `Utils.getProcessName` et al.

run is used when CoarseGrainedExecutorBackend standalone application is <<main, launched>>.

== [[RegisteredExecutor]] Creating Single Managed Executor -- `RegisteredExecutor` Message Handler

[source, scala]
----
RegisteredExecutor
extends CoarseGrainedClusterMessage with RegisterExecutorResponse
----

When `RegisteredExecutor` is received, you should see the following INFO in the logs:

```
INFO CoarseGrainedExecutorBackend: Successfully registered with driver
```

CoarseGrainedExecutorBackend executor:Executor.md#creating-instance[creates a `Executor`] (with `isLocal` disabled) that becomes the single managed <<executor, Executor>>.

NOTE: CoarseGrainedExecutorBackend uses `executorId`, `hostname`, `env`, `userClassPath` to create the `Executor` that are specified when CoarseGrainedExecutorBackend <<creating-instance, is created>>.

If creating the `Executor` fails with a non-fatal exception, `RegisteredExecutor` <<exitExecutor, terminates CoarseGrainedExecutorBackend>> with the reason:

```text
Unable to create executor due to [message]
```

NOTE: `RegisteredExecutor` is sent when `CoarseGrainedSchedulerBackend` RPC Endpoint [receives a `RegisterExecutor`](../scheduler/DriverEndpoint.md#RegisterExecutor) (that is sent right before `CoarseGrainedExecutorBackend` RPC Endpoint <<onStart, starts accepting messages>> which happens when `CoarseGrainedExecutorBackend` <<run, is started>>).

== [[RegisterExecutorFailed]] RegisterExecutorFailed

[source, scala]
----
RegisterExecutorFailed(message)
----

When a `RegisterExecutorFailed` message arrives, the following ERROR is printed out to the logs:

```
ERROR CoarseGrainedExecutorBackend: Slave registration failed: [message]
```

CoarseGrainedExecutorBackend then exits with the exit code `1`.

== [[KillTask]] Killing Tasks -- `KillTask` Message Handler

`KillTask(taskId, _, interruptThread)` message kills a task (calls `Executor.killTask`).

If an executor has not been initialized yet (FIXME: why?), the following ERROR message is printed out to the logs and CoarseGrainedExecutorBackend exits:

```
ERROR Received KillTask command but executor was null
```

== [[StopExecutor]] StopExecutor Handler

[source, scala]
----
case object StopExecutor
extends CoarseGrainedClusterMessage
----

When `StopExecutor` is received, the handler turns <<stopping, stopping>> internal flag on. You should see the following INFO message in the logs:

```
INFO CoarseGrainedExecutorBackend: Driver commanded a shutdown
```

In the end, the handler sends a <<Shutdown, Shutdown>> message to itself.

`StopExecutor` message is sent when `CoarseGrainedSchedulerBackend` RPC Endpoint (aka `DriverEndpoint`) processes [StopExecutors](../scheduler/DriverEndpoint.md#StopExecutors) or [RemoveExecutor](../scheduler/DriverEndpoint.md#RemoveExecutor) messages.

== [[Shutdown]] Shutdown Handler

[source, scala]
----
case object Shutdown
extends CoarseGrainedClusterMessage
----

`Shutdown` turns <<stopping, stopping>> internal flag on and starts the `CoarseGrainedExecutorBackend-stop-executor` thread that executor:Executor.md#stop[stops the owned `Executor`] (using <<executor, executor>> reference).

NOTE: `Shutdown` message is sent exclusively when <<StopExecutor, CoarseGrainedExecutorBackend receives `StopExecutor`>>.

== [[exitExecutor]] Terminating CoarseGrainedExecutorBackend (and Notifying Driver with RemoveExecutor) -- `exitExecutor` Method

[source, scala]
----
exitExecutor(
  code: Int,
  reason: String,
  throwable: Throwable = null,
  notifyDriver: Boolean = true): Unit
----

When `exitExecutor` is executed, you should see the following ERROR message in the logs (followed by `throwable` if available):

```text
Executor self-exiting due to : [reason]
```

If `notifyDriver` is enabled (it is by default) `exitExecutor` informs the <<driver, driver>> that the executor should be removed (by sending a [blocking `RemoveExecutor` message](../scheduler/DriverEndpoint.md#RemoveExecutor) with <<executorId, executor id>> and a `ExecutorLossReason` with the input `reason`).

You may see the following WARN message in the logs when the notification fails.

```text
Unable to notify the driver due to [message]
```

In the end, `exitExecutor` terminates the CoarseGrainedExecutorBackend JVM process with the status `code`.

NOTE: `exitExecutor` uses Java's https://docs.oracle.com/javase/8/docs/api/java/lang/System.html#exit-int-[System.exit] and initiates JVM's shutdown sequence (and executing all registered shutdown hooks).

[NOTE]
====
`exitExecutor` is used when:

* CoarseGrainedExecutorBackend fails to <<onStart, associate with the driver>>, <<RegisteredExecutor, create a managed executor>> or <<RegisterExecutorFailed, register with the driver>>

* no <<executor, executor>> has been created before <<LaunchTask, launch>> or <<KillTask, kill>> task requests

* <<onDisconnected, driver has disconnected>>.
====

== [[onDisconnected]] `onDisconnected` Callback

CAUTION: FIXME

== [[start]] `start` Method

CAUTION: FIXME

== [[stop]] `stop` Method

CAUTION: FIXME

== [[requestTotalExecutors]] `requestTotalExecutors`

CAUTION: FIXME

== [[extractLogUrls]] Extracting Log URLs -- `extractLogUrls` Method

CAUTION: FIXME

== [[internal-properties]] Internal Properties

=== [[ser]] SerializerInstance

serializer:SerializerInstance.md[SerializerInstance]

Initialized when <<creating-instance, CoarseGrainedExecutorBackend is created>>.

NOTE: CoarseGrainedExecutorBackend uses the input `env` to core:SparkEnv.md#closureSerializer[access `closureSerializer`].

=== [[stopping]] stopping Flag

Enabled when CoarseGrainedExecutorBackend gets notified to <<StopExecutor, stop itself>> or <<Shutdown, shut down the managed executor>>.

Default: `false`

Used when CoarseGrainedExecutorBackend RPC Endpoint gets notified that <<onDisconnected, a remote RPC endpoint disconnected>>.

=== [[executor]] Executor

Single managed coarse-grained executor:Executor.md#coarse-grained-executor[Executor] managed exclusively by the CoarseGrainedExecutorBackend to forward <<LaunchTask, launch>> and <<KillTask, kill>> task requests to from the driver.

Initialized after CoarseGrainedExecutorBackend <<RegisteredExecutor, has registered with `CoarseGrainedSchedulerBackend`>> and stopped when CoarseGrainedExecutorBackend gets requested to <<Shutdown, shut down>>.
-->

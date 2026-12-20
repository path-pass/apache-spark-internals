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
`statusUpdate` creates a [StatusUpdate](../scheduler/DriverEndpoint.md#StatusUpdate) (with the input `taskId`, `state`, and `data` together with the [executor id](#executorId)) and sends it to the [driver](#driver) (if connected already).

**CoarseGrainedExecutorBackend Sending Task Status Updates to Driver's CoarseGrainedScheduler Endpoint**

![](../images/executor/CoarseGrainedExecutorBackend-statusUpdate.png)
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

<span id="messages"></span>

**CoarseGrainedExecutorBackend's RPC Messages**

| Message | Description |
|---|---|
| [KillTask](#KillTask) |  |
| [LaunchTask](#LaunchTask) | Forwards launch task requests from the driver to the single managed coarse-grained [executor](#executor). |
| RegisterExecutorFailed |  |
| [StopExecutor](#StopExecutor) |  |
| [Shutdown](#Shutdown) |  |

## Forwarding Launch Task Request to Executor (from Driver) -- `LaunchTask` Message Handler { #LaunchTask }

```scala
LaunchTask(data: SerializableBuffer) extends CoarseGrainedClusterMessage
```

!!! note

    CoarseGrainedExecutorBackend acts as a proxy between the driver and the managed single [executor](#executor) and merely re-packages `LaunchTask` payload (as serialized `data`) to pass it along for execution.

`LaunchTask` first [decodes `TaskDescription` from `data`](../scheduler/TaskDescription.md#decode). You should see the following INFO message in the logs:

```
INFO CoarseGrainedExecutorBackend: Got assigned task [id]
```

`LaunchTask` then [launches the task on the executor](Executor.md#launchTask) (passing itself as the owning [ExecutorBackend](ExecutorBackend.md) and decoded [TaskDescription](../scheduler/TaskDescription.md)).

If [executor](#executor) is not available, `LaunchTask` terminates CoarseGrainedExecutorBackend with the error code `1` and `ExecutorLossReason` with the following message:

```text
Received LaunchTask command but executor was null
```

!!! note

    `LaunchTask` is sent when `CoarseGrainedSchedulerBackend` is requested to [launch tasks](../scheduler/DriverEndpoint.md#launchTasks) (one `LaunchTask` per task).

## Driver's URL { #driverURL }

The driver's URL is of the format `spark://[RpcEndpoint name]@[hostname]:[port]`, e.g. `spark://CoarseGrainedScheduler@192.168.1.6:64859`.

## Launching CoarseGrainedExecutorBackend Standalone Application (in Resource Container) { #main }

CoarseGrainedExecutorBackend is a standalone application (i.e. comes with main entry method) that parses command-line arguments and runs CoarseGrainedExecutorBackend's Executor RPC endpoint to communicate with the driver.

<span id="command-line-arguments"></span>

**CoarseGrainedExecutorBackend Command-Line Arguments**

<table markdown="1">
<tr markdown="1">
<th markdown="span">Argument</th>
<th markdown="span">Required?</th>
<th markdown="span">Description</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="driver-url"></span> `--driver-url`

</td>
<td markdown="block">

yes

</td>
<td markdown="block">

Driver's URL. See driver's URL

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="executor-id"></span> `--executor-id`

</td>
<td markdown="block">

yes

</td>
<td markdown="block">

Executor id

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="hostname"></span> `--hostname`

</td>
<td markdown="block">

yes

</td>
<td markdown="block">

Host name

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="cores"></span> `--cores`

</td>
<td markdown="block">

yes

</td>
<td markdown="block">

Number of cores (that must be greater than `0`).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="app-id"></span> `--app-id`

</td>
<td markdown="block">

yes

</td>
<td markdown="block">

Application id

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="worker-url"></span> `--worker-url`

</td>
<td markdown="block">

no

</td>
<td markdown="block">

Worker's URL, e.g. `spark://Worker@192.168.1.6:64557`

!!! note

    `--worker-url` is only used in Spark Standalone to enforce fate-sharing with the worker.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="user-class-path"></span> `--user-class-path`

</td>
<td markdown="block">

no

</td>
<td markdown="block">

User-defined class path entry which can be an URL or path to a resource (often a jar file) to be added to CLASSPATH; can be specified multiple times.

</td>
</tr>
</table>

When executed with unrecognized command-line arguments or required arguments are missing, main shows the usage help and exits (with exit status `1`).

```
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
```

main is used when:

* (Spark Standalone) StandaloneSchedulerBackend is requested to start

* (Spark on YARN) ExecutorRunnable is requested to start (in a YARN resource container).

* (Spark on Mesos) MesosCoarseGrainedSchedulerBackend is requested to launch Spark executors

## Starting CoarseGrainedExecutorBackend { #run }

```scala
run(
  driverUrl: String,
  executorId: String,
  hostname: String,
  cores: Int,
  appId: String,
  workerUrl: Option[String],
  userClassPath: scala.Seq[URL]): Unit
```

When executed, `run` executes `Utils.initDaemon(log)`.

!!! caution

    FIXME What does `initDaemon` do?

!!! note

    `run` runs itself with a Hadoop `UserGroupInformation` (as a thread local variable distributed to child threads for authenticating HDFS and YARN calls).

!!! note

    `run` expects a clear `hostname` with no `:` included (for a port perhaps).

<span id="run-driverPropsFetcher"></span>
`run` uses [spark.executor.port](Executor.md) Spark property (or `0` if not set) for the port to [create a `RpcEnv`](../rpc/index.md) called *driverPropsFetcher* (together with the input `hostname` and `clientMode` enabled).

`run` [resolves `RpcEndpointRef` for the input `driverUrl`](../rpc/index.md) and requests `SparkAppConfig` (by posting a blocking `RetrieveSparkAppConfig`).

!!! important

    This is the first moment when CoarseGrainedExecutorBackend initiates communication with the driver available at `driverUrl` through `RpcEnv`.

`run` uses `SparkAppConfig` to get the driver's `sparkProperties` and adds [spark.app.id](../SparkConf.md) Spark property with the value of the input `appId`.

`run` [shuts `driverPropsFetcher` RPC Endpoint down](../rpc/index.md).

`run` creates a [SparkConf](../SparkConf.md) using the Spark properties fetched from the driver, i.e. with the [executor-related Spark settings](../SparkConf.md) if they [were missing](../SparkConf.md) and the [rest unconditionally](../SparkConf.md).

If spark.yarn.credentials.file Spark property is defined in `SparkConf`, you should see the following INFO message in the logs:

```
INFO Will periodically update credentials from: [spark.yarn.credentials.file]
```

`run` requests the current `SparkHadoopUtil` to start start the credential updater.

!!! note

    `run` uses SparkHadoopUtil.get to access the current `SparkHadoopUtil`.

`run` [creates `SparkEnv` for executors](../SparkEnv.md#createExecutorEnv) (with the input `executorId`, `hostname` and `cores`, and `isLocal` disabled).

!!! important

    This is the moment when `SparkEnv` gets created with all the executor services.

`run` [sets up an RPC endpoint](../rpc/index.md) with the name *Executor* and [CoarseGrainedExecutorBackend](#creating-instance) as the endpoint.

(only in Spark Standalone) If the optional input `workerUrl` was defined, `run` sets up an RPC endpoint with the name *WorkerWatcher* and `WorkerWatcher` RPC endpoint.

!!! note

    The optional input `workerUrl` is defined only when `--worker-url` command-line argument was used to launch CoarseGrainedExecutorBackend standalone application.

    `--worker-url` is only used in Spark Standalone.

``run``'s main thread is blocked until [`RpcEnv` terminates](../rpc/index.md) and only the RPC endpoints process RPC messages.

Once `RpcEnv` has terminated, `run` stops the credential updater.

!!! caution

    FIXME Think of the place for `Utils.initDaemon`, `Utils.getProcessName` et al.

run is used when CoarseGrainedExecutorBackend standalone application is launched.

## Creating Single Managed Executor -- `RegisteredExecutor` Message Handler { #RegisteredExecutor }

```scala
RegisteredExecutor
extends CoarseGrainedClusterMessage with RegisterExecutorResponse
```

When `RegisteredExecutor` is received, you should see the following INFO in the logs:

```
INFO CoarseGrainedExecutorBackend: Successfully registered with driver
```

CoarseGrainedExecutorBackend [creates a `Executor`](Executor.md#creating-instance) (with `isLocal` disabled) that becomes the single managed [Executor](#executor).

!!! note

    CoarseGrainedExecutorBackend uses `executorId`, `hostname`, `env`, `userClassPath` to create the `Executor` that are specified when CoarseGrainedExecutorBackend [is created](#creating-instance).

If creating the `Executor` fails with a non-fatal exception, `RegisteredExecutor` terminates CoarseGrainedExecutorBackend with the reason:

```text
Unable to create executor due to [message]
```

!!! note

    `RegisteredExecutor` is sent when `CoarseGrainedSchedulerBackend` RPC Endpoint [receives a `RegisterExecutor`](../scheduler/DriverEndpoint.md#RegisterExecutor) (that is sent right before `CoarseGrainedExecutorBackend` RPC Endpoint [starts accepting messages](#onStart) which happens when `CoarseGrainedExecutorBackend` is started).

## RegisterExecutorFailed { #RegisterExecutorFailed }

```scala
RegisterExecutorFailed(message)
```

When a `RegisterExecutorFailed` message arrives, the following ERROR is printed out to the logs:

```
ERROR CoarseGrainedExecutorBackend: Slave registration failed: [message]
```

CoarseGrainedExecutorBackend then exits with the exit code `1`.

## Killing Tasks -- `KillTask` Message Handler { #KillTask }

`KillTask(taskId, _, interruptThread)` message kills a task (calls `Executor.killTask`).

If an executor has not been initialized yet (FIXME: why?), the following ERROR message is printed out to the logs and CoarseGrainedExecutorBackend exits:

```
ERROR Received KillTask command but executor was null
```

## StopExecutor Handler { #StopExecutor }

```scala
case object StopExecutor
extends CoarseGrainedClusterMessage
```

When `StopExecutor` is received, the handler turns stopping internal flag on. You should see the following INFO message in the logs:

```
INFO CoarseGrainedExecutorBackend: Driver commanded a shutdown
```

In the end, the handler sends a [Shutdown](#Shutdown) message to itself.

`StopExecutor` message is sent when `CoarseGrainedSchedulerBackend` RPC Endpoint (aka `DriverEndpoint`) processes [StopExecutors](../scheduler/DriverEndpoint.md#StopExecutors) or [RemoveExecutor](../scheduler/DriverEndpoint.md#RemoveExecutor) messages.

## Shutdown Handler { #Shutdown }

```scala
case object Shutdown
extends CoarseGrainedClusterMessage
```

`Shutdown` turns stopping internal flag on and starts the `CoarseGrainedExecutorBackend-stop-executor` thread that [stops the owned `Executor`](Executor.md) (using [executor](#executor) reference).

!!! note

    `Shutdown` message is sent exclusively when [CoarseGrainedExecutorBackend receives `StopExecutor`](../local/LocalEndpoint.md#StopExecutor).

## Terminating CoarseGrainedExecutorBackend (and Notifying Driver with RemoveExecutor) -- `exitExecutor` Method { #exitExecutor }

```scala
exitExecutor(
  code: Int,
  reason: String,
  throwable: Throwable = null,
  notifyDriver: Boolean = true): Unit
```

When `exitExecutor` is executed, you should see the following ERROR message in the logs (followed by `throwable` if available):

```text
Executor self-exiting due to : [reason]
```

If `notifyDriver` is enabled (it is by default) `exitExecutor` informs the [driver](#driver) that the executor should be removed (by sending a [blocking `RemoveExecutor` message](../scheduler/DriverEndpoint.md#RemoveExecutor) with [executor id](#executorId) and a `ExecutorLossReason` with the input `reason`).

You may see the following WARN message in the logs when the notification fails.

```text
Unable to notify the driver due to [message]
```

In the end, `exitExecutor` terminates the CoarseGrainedExecutorBackend JVM process with the status `code`.

!!! note

    `exitExecutor` uses Java's [System.exit](https://docs.oracle.com/javase/8/docs/api/java/lang/System.html#exit-int-) and initiates JVM's shutdown sequence (and executing all registered shutdown hooks).

!!! note

    `exitExecutor` is used when:

    * CoarseGrainedExecutorBackend fails to [associate with the driver](#onStart), [create a managed executor](#RegisteredExecutor) or register with the driver

    * no [executor](#executor) has been created before launch or kill task requests

    * driver has disconnected.

## `onDisconnected` Callback { #onDisconnected }

!!! caution

    FIXME

## `start` Method { #start }

!!! caution

    FIXME

## `stop` Method { #stop }

!!! caution

    FIXME

## `requestTotalExecutors` { #requestTotalExecutors }

!!! caution

    FIXME

## Extracting Log URLs -- `extractLogUrls` Method { #extractLogUrls }

!!! caution

    FIXME

## Internal Properties { #internal-properties }

### SerializerInstance { #ser }

[SerializerInstance](../serializer/SerializerInstance.md)

Initialized when [CoarseGrainedExecutorBackend is created](#creating-instance).

!!! note

    CoarseGrainedExecutorBackend uses the input `env` to [access `closureSerializer`](../SparkEnv.md#closureSerializer).

### stopping Flag { #stopping }

Enabled when CoarseGrainedExecutorBackend gets notified to [stop itself](../local/LocalEndpoint.md#StopExecutor) or shut down the managed executor.

Default: `false`

Used when CoarseGrainedExecutorBackend RPC Endpoint gets notified that a remote RPC endpoint disconnected.

### Executor { #executor }

Single managed coarse-grained [Executor](Executor.md) managed exclusively by the CoarseGrainedExecutorBackend to forward launch and kill task requests to from the driver.

Initialized after CoarseGrainedExecutorBackend [has registered with `CoarseGrainedSchedulerBackend`](#RegisteredExecutor) and stopped when CoarseGrainedExecutorBackend gets requested to shut down.
-->

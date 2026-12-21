# CoarseGrainedExecutorBackend { #coarsegrainedexecutorbackend }

`CoarseGrainedExecutorBackend` 是一种 [ExecutorBackend](ExecutorBackend.md)，负责控制单个 [executor](#executor) 的生命周期。

`CoarseGrainedExecutorBackend` 是一个 `IsolatedThreadSafeRpcEndpoint`，它会在接收[消息](#messages)之前[连接到 driver](#onStart)，并在 driver 断开连接时关闭。

`CoarseGrainedExecutorBackend` 可以接收以下消息：

* [DecommissionExecutor](#DecommissionExecutor)
* KillTask
* LaunchTask
* [RegisteredExecutor](#RegisteredExecutor)
* Shutdown
* StopExecutor
* UpdateDelegationTokens

启动后，`CoarseGrainedExecutorBackend` 会立即连接到上级的 [CoarseGrainedSchedulerBackend](../scheduler/CoarseGrainedSchedulerBackend.md)，告知对方自己已准备好启动任务。

`CoarseGrainedExecutorBackend` [注册 Executor RPC 端点](#creating-instance)，用于与 driver 上的 [DriverEndpoint](../scheduler/DriverEndpoint.md) 通信。

![CoarseGrainedExecutorBackend 与 driver 的 CoarseGrainedSchedulerBackend 端点通信](../images/executor/CoarseGrainedExecutorBackend.png)

`CoarseGrainedExecutorBackend` 定期向 driver 发送 [executor 状态更新](#statusUpdate)，让 [Spark 调度器](../scheduler/index.md)及时了解可用于任务调度的空闲 CPU 核心数。

![CoarseGrainedExecutorBackend 向 driver 的 CoarseGrainedScheduler 端点发送任务状态更新](../images/executor/CoarseGrainedExecutorBackend-statusUpdate.png)

`CoarseGrainedExecutorBackend`（作为独立应用程序）在资源容器中启动。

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
    [driverUrl](#driverUrl)、[executorId](#executorId)、[hostname](#hostname)、[cores](#cores) 和 userClassPath 对应于 `CoarseGrainedExecutorBackend` 独立应用程序的命令行参数。

启动 CoarseGrainedExecutorBackend 独立应用程序时会创建 `CoarseGrainedExecutorBackend`。

## Executor { #executor }

`CoarseGrainedExecutorBackend` 管理单个 [Executor](Executor.md) 的生命周期：

* [收到 RegisteredExecutor 消息](#RegisteredExecutor)时[创建](Executor.md#creating-instance) `Executor`
* 收到 Shutdown 消息时[停止](Executor.md) `Executor`（在单独的 `CoarseGrainedExecutorBackend-stop-executor` 线程中进行）

`Executor` 用于以下操作：

* decommissionSelf
* [启动任务](Executor.md#launchTask)（收到 LaunchTask 消息时）
* [杀死任务](Executor.md)（收到 KillTask 消息时）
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
`statusUpdate` 创建一个 [StatusUpdate](../scheduler/DriverEndpoint.md#StatusUpdate)（包含输入的 `taskId`、`state` 和 `data`，以及 [executor ID](#executorId)），并把它发送给 [driver](#driver)（如果已经连接）。

**CoarseGrainedExecutorBackend 向 driver 的 CoarseGrainedScheduler 端点发送任务状态更新**

![](../images/executor/CoarseGrainedExecutorBackend-statusUpdate.png)
-->

## 启动 { #onStart }

??? note "RpcEndpoint"

    ```scala
    onStart(): Unit
    ```

    `onStart` 是 [RpcEndpoint](../rpc/RpcEndpoint.md#onStart) 抽象的一部分。

启用 [spark.decommission.enabled](../configuration-properties.md) 时，`onStart`……FIXME

`onStart` 会记录如下 INFO 日志（其中包含 [driverUrl](#driverUrl)）：

```text
Connecting to driver: [driverUrl]
```

`onStart` 为 `shuffle` 模块[构建传输相关的配置](../network/SparkTransportConf.md#fromSparkConf)。

如果给定了 [resourcesFileOpt](#resourcesFileOpt)，`onStart` 会对它执行 parseOrFindResources，并初始化用于保存 `ResourceInformation` 的内部注册表 _resources。

`onStart` 以给定的 [driverUrl](#driverUrl) 调用 [asyncSetupEndpointRefByURI](../rpc/RpcEnv.md#asyncSetupEndpointRefByURI)。

如果成功，`onStart` 会初始化内部字段 driver。

`onStart` 通过注册表 [executorBackend](../SparkEnv.md)，让其他 Spark 服务可以访问这个 `CoarseGrainedExecutorBackend`。

`onStart` 以阻塞方式发送 [RegisterExecutor](../scheduler/CoarseGrainedSchedulerBackend.md) 消息。如果成功，`onStart` 会向自身发送一条 [RegisteredExecutor](#RegisteredExecutor) 消息。

如果任何一步失败，`onStart` 都会终止该 CoarseGrainedExecutorBackend，不通知 driver。错误码为 `1`，原因为：

```text
Cannot register with driver: [driverUrl]
```

## 消息 { #messages }

### DecommissionExecutor { #DecommissionExecutor }

调用 `CoarseGrainedSchedulerBackend` 的 [decommissionExecutors](../scheduler/CoarseGrainedSchedulerBackend.md) 时会发出 `DecommissionExecutor`。

收到该消息时，`CoarseGrainedExecutorBackend` 执行 decommissionSelf。

### RegisteredExecutor { #RegisteredExecutor }

收到该消息时，`CoarseGrainedExecutorBackend` 会记录如下 INFO 日志：

```text
Successfully registered with driver
```

`CoarseGrainedExecutorBackend`（使用给定的 [executorId](#executorId) 和 [hostname](#hostname)）初始化它管理的唯一 [Executor](#executor)，并向 driver 回送一条 LaunchedExecutor 消息。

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
## 待审校

<span id="messages"></span>

**CoarseGrainedExecutorBackend 的 RPC 消息**

| 消息 | 说明 |
|---|---|
| [KillTask](#KillTask) |  |
| [LaunchTask](#LaunchTask) | 把来自 driver 的启动任务请求转发给该后端管理的唯一粗粒度 [executor](#executor)。 |
| RegisterExecutorFailed |  |
| [StopExecutor](#StopExecutor) |  |
| [Shutdown](#Shutdown) |  |

## 将来自 driver 的任务启动请求转发给 executor：消息处理器 `LaunchTask` { #LaunchTask }

```scala
LaunchTask(data: SerializableBuffer) extends CoarseGrainedClusterMessage
```

!!! note

    CoarseGrainedExecutorBackend 充当 driver 与该后端管理的唯一 [executor](#executor) 之间的代理，只是把 `LaunchTask` 的载荷重新打包（作为序列化的 `data`），再传递下去执行。

`LaunchTask` 首先[从 `data` 解码出 `TaskDescription`](../scheduler/TaskDescription.md#decode)。日志中会出现如下 INFO 消息：

```
INFO CoarseGrainedExecutorBackend: Got assigned task [id]
```

然后，`LaunchTask` [在 executor 上启动该任务](Executor.md#launchTask)（将自身作为管理该 executor 的 [ExecutorBackend](ExecutorBackend.md)，连同解码得到的 [TaskDescription](../scheduler/TaskDescription.md) 一并传入）。

如果 [executor](#executor) 不可用，`LaunchTask` 会以错误码 `1` 和带有如下消息的 `ExecutorLossReason` 终止 CoarseGrainedExecutorBackend：

```text
Received LaunchTask command but executor was null
```

!!! note

    请求 `CoarseGrainedSchedulerBackend` [启动任务](../scheduler/DriverEndpoint.md#launchTasks)时，会发送 `LaunchTask`（每个任务一条 `LaunchTask`）。

## driver 的 URL { #driverURL }

driver 的 URL 格式为 `spark://[RpcEndpoint name]@[hostname]:[port]`，例如 `spark://CoarseGrainedScheduler@192.168.1.6:64859`。

## （在资源容器中）启动 CoarseGrainedExecutorBackend 独立应用程序 { #main }

CoarseGrainedExecutorBackend 是一个独立应用程序（即带有 main 入口方法），它解析命令行参数，并运行 CoarseGrainedExecutorBackend 的 Executor RPC 端点，与 driver 通信。

<span id="command-line-arguments"></span>

**CoarseGrainedExecutorBackend 的命令行参数**

<table markdown="1">
<tr markdown="1">
<th markdown="span">参数</th>
<th markdown="span">是否必需</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="driver-url"></span> `--driver-url`

</td>
<td markdown="block">

是

</td>
<td markdown="block">

driver 的 URL。参见 driver 的 URL

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="executor-id"></span> `--executor-id`

</td>
<td markdown="block">

是

</td>
<td markdown="block">

executor ID

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="hostname"></span> `--hostname`

</td>
<td markdown="block">

是

</td>
<td markdown="block">

主机名

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="cores"></span> `--cores`

</td>
<td markdown="block">

是

</td>
<td markdown="block">

核数（必须大于 `0`）。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="app-id"></span> `--app-id`

</td>
<td markdown="block">

是

</td>
<td markdown="block">

应用程序 ID

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="worker-url"></span> `--worker-url`

</td>
<td markdown="block">

否

</td>
<td markdown="block">

worker 的 URL，例如 `spark://Worker@192.168.1.6:64557`

!!! note

    `--worker-url` 只在 Spark Standalone 中使用，用于强制与 worker 同生共死（fate-sharing）。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="user-class-path"></span> `--user-class-path`

</td>
<td markdown="block">

否

</td>
<td markdown="block">

用户自定义的类路径条目，可以是 URL，也可以是资源路径（资源通常是 jar 文件）。该条目会添加到 CLASSPATH，可以多次指定。

</td>
</tr>
</table>

如果执行时遇到无法识别的命令行参数，或缺少必需参数，main 会显示用法帮助并退出（退出状态为 `1`）。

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

以下情况会使用 main：

* （Spark Standalone）调用 StandaloneSchedulerBackend 的 start 方法时

* （Spark on YARN）（在 YARN 资源容器中）调用 ExecutorRunnable 的 start 方法时

* （Spark on Mesos）MesosCoarseGrainedSchedulerBackend 启动 Spark executor 时

## 启动 CoarseGrainedExecutorBackend { #run }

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

执行时，`run` 会调用 `Utils.initDaemon(log)`。

!!! caution

    FIXME `initDaemon` 做什么？

!!! note

    `run` 使用 Hadoop `UserGroupInformation` 所表示的用户身份运行。该对象作为线程局部变量传递给子线程，用于对 HDFS 和 YARN 调用进行认证。

!!! note

    `run` 要求 `hostname` 是不含 `:` 的纯主机名（`:` 可能用于分隔端口号）。

<span id="run-driverPropsFetcher"></span>
`run` 使用 Spark 属性 [spark.executor.port](Executor.md)（未设置时为 `0`）作为端口，[创建一个名为 *driverPropsFetcher* 的 `RpcEnv`](../rpc/index.md)（同时传入给定的 `hostname`，并启用 `clientMode`）。

`run` [为输入的 `driverUrl` 解析出 `RpcEndpointRef`](../rpc/index.md)，并通过发送阻塞式 `RetrieveSparkAppConfig` 消息请求 `SparkAppConfig`。

!!! important

    这是 CoarseGrainedExecutorBackend 第一次通过 `RpcEnv` 与位于 `driverUrl` 的 driver 建立通信。

`run` 使用 `SparkAppConfig` 获取 driver 的 `sparkProperties`，并添加 Spark 属性 [spark.app.id](../SparkConf.md)，其值为输入的 `appId`。

`run` [关闭 RPC 端点 `driverPropsFetcher`](../rpc/index.md)。

`run` 使用从 driver 拉取的 Spark 属性创建一个 [SparkConf](../SparkConf.md)：[与 executor 相关的 Spark 设置](../SparkConf.md)只在[缺失](../SparkConf.md)时设置，[其余设置则无条件设置](../SparkConf.md)。

如果 `SparkConf` 中定义了 Spark 属性 spark.yarn.credentials.file，日志中会出现如下 INFO 消息：

```
INFO Will periodically update credentials from: [spark.yarn.credentials.file]
```

`run` 请求当前的 `SparkHadoopUtil` 启动凭据更新器。

!!! note

    `run` 使用 SparkHadoopUtil.get 访问当前的 `SparkHadoopUtil`。

`run` [为 executor 创建 `SparkEnv`](../SparkEnv.md#createExecutorEnv)（传入给定的 `executorId`、`hostname` 和 `cores`，并禁用 `isLocal`）。

!!! important

    此时会创建带有所有 executor 服务的 `SparkEnv`。

`run` [注册一个 RPC 端点](../rpc/index.md)，名称为 *Executor*，端点为 [CoarseGrainedExecutorBackend](#creating-instance)。

（仅限 Spark Standalone）如果定义了可选的输入 `workerUrl`，`run` 会注册一个名为 *WorkerWatcher* 的 RPC 端点，端点为 `WorkerWatcher`。

!!! note

    只有使用命令行参数 `--worker-url` 启动 CoarseGrainedExecutorBackend 独立应用程序时，才会定义可选的输入 `workerUrl`。

    `--worker-url` 只在 Spark Standalone 中使用。

`run` 的主线程会一直阻塞，直到 [`RpcEnv` 终止](../rpc/index.md)；期间只有 RPC 端点在处理 RPC 消息。

`RpcEnv` 终止后，`run` 停止凭据更新器。

!!! caution

    FIXME 考虑 `Utils.initDaemon`、`Utils.getProcessName` 等的位置。

启动 CoarseGrainedExecutorBackend 独立应用程序时，会使用 run。

## 创建该后端管理的唯一 Executor：消息处理器 `RegisteredExecutor` { #RegisteredExecutor }

```scala
RegisteredExecutor
extends CoarseGrainedClusterMessage with RegisterExecutorResponse
```

收到 `RegisteredExecutor` 时，日志中会出现如下 INFO 消息：

```
INFO CoarseGrainedExecutorBackend: Successfully registered with driver
```

CoarseGrainedExecutorBackend [创建一个 `Executor`](Executor.md#creating-instance)（禁用 `isLocal`），它就成为该后端管理的唯一 [Executor](#executor)。

!!! note

    CoarseGrainedExecutorBackend 使用 `executorId`、`hostname`、`env` 和 `userClassPath` 创建该 `Executor`，这些值都是在[创建](#creating-instance) CoarseGrainedExecutorBackend 时指定的。

如果创建 `Executor` 时出现非致命异常，`RegisteredExecutor` 会以如下原因终止 CoarseGrainedExecutorBackend：

```text
Unable to create executor due to [message]
```

!!! note

    RPC 端点 `CoarseGrainedSchedulerBackend` [收到 `RegisterExecutor`](../scheduler/DriverEndpoint.md#RegisterExecutor) 时，会发送 `RegisteredExecutor`。`RegisterExecutor` 是在 RPC 端点 `CoarseGrainedExecutorBackend` [开始接收消息](#onStart)之前发送的，这发生在 `CoarseGrainedExecutorBackend` 启动时。

## RegisterExecutorFailed { #RegisterExecutorFailed }

```scala
RegisterExecutorFailed(message)
```

收到 `RegisterExecutorFailed` 消息时，日志中会打印如下 ERROR：

```
ERROR CoarseGrainedExecutorBackend: Slave registration failed: [message]
```

然后，CoarseGrainedExecutorBackend 以退出码 `1` 退出。

## 杀死任务：消息处理器 `KillTask` { #KillTask }

`KillTask(taskId, _, interruptThread)` 消息会杀死一个任务（调用 `Executor.killTask`）。

如果 executor 尚未初始化（FIXME：为什么？），日志中会打印如下 ERROR 消息，并且 CoarseGrainedExecutorBackend 退出：

```
ERROR Received KillTask command but executor was null
```

## StopExecutor 处理器 { #StopExecutor }

```scala
case object StopExecutor
extends CoarseGrainedClusterMessage
```

收到 `StopExecutor` 时，处理器会打开内部标志 stopping。日志中会出现如下 INFO 消息：

```
INFO CoarseGrainedExecutorBackend: Driver commanded a shutdown
```

最后，处理器向自身发送一条 [Shutdown](#Shutdown) 消息。

RPC 端点 `CoarseGrainedSchedulerBackend`（又称 `DriverEndpoint`）处理 [StopExecutors](../scheduler/DriverEndpoint.md#StopExecutors) 或 [RemoveExecutor](../scheduler/DriverEndpoint.md#RemoveExecutor) 消息时，会发送 `StopExecutor` 消息。

## Shutdown 处理器 { #Shutdown }

```scala
case object Shutdown
extends CoarseGrainedClusterMessage
```

`Shutdown` 打开内部标志 stopping，并启动线程 `CoarseGrainedExecutorBackend-stop-executor`，该线程通过 [executor](#executor) 引用[停止后端管理的 `Executor`](Executor.md)。

!!! note

    只有 CoarseGrainedExecutorBackend 收到 `StopExecutor` 时，才会发送 `Shutdown` 消息。

## 终止 CoarseGrainedExecutorBackend（并用 RemoveExecutor 通知 driver）：方法 `exitExecutor` { #exitExecutor }

```scala
exitExecutor(
  code: Int,
  reason: String,
  throwable: Throwable = null,
  notifyDriver: Boolean = true): Unit
```

执行 `exitExecutor` 时，日志中会出现如下 ERROR 消息（如果有 `throwable`，会跟在后面）：

```text
Executor self-exiting due to : [reason]
```

如果启用了 `notifyDriver`（默认启用），`exitExecutor` 会通知 [driver](#driver) 应移除该 executor（发送一条[阻塞式的 `RemoveExecutor` 消息](../scheduler/DriverEndpoint.md#RemoveExecutor)，其中包含 [executor ID](#executorId) 和一个带有输入 `reason` 的 `ExecutorLossReason`）。

通知失败时，日志中可能出现如下 WARN 消息。

```text
Unable to notify the driver due to [message]
```

最后，`exitExecutor` 以状态 `code` 终止 CoarseGrainedExecutorBackend 的 JVM 进程。

!!! note

    `exitExecutor` 使用 Java 的 [System.exit](https://docs.oracle.com/javase/8/docs/api/java/lang/System.html#exit-int-)，启动 JVM 的关闭流程（并执行所有已注册的关闭钩子）。

!!! note

    以下情况会使用 `exitExecutor`：

    * CoarseGrainedExecutorBackend 未能[与 driver 建立关联](#onStart)、[创建受管理的 executor](#RegisteredExecutor) 或向 driver 注册

    * 收到启动或杀死任务的请求时，尚未创建 [executor](#executor)

    * driver 已断开连接。

## 回调 `onDisconnected` { #onDisconnected }

!!! caution

    FIXME

## 方法 `start` { #start }

!!! caution

    FIXME

## 方法 `stop` { #stop }

!!! caution

    FIXME

## `requestTotalExecutors` { #requestTotalExecutors }

!!! caution

    FIXME

## 提取日志 URL：方法 `extractLogUrls` { #extractLogUrls }

!!! caution

    FIXME

## 内部属性 { #internal-properties }

### SerializerInstance { #ser }

[SerializerInstance](../serializer/SerializerInstance.md)

[创建 CoarseGrainedExecutorBackend](#creating-instance) 时初始化。

!!! note

    CoarseGrainedExecutorBackend 使用输入的 `env` [访问 `closureSerializer`](../SparkEnv.md#closureSerializer)。

### 标志 stopping { #stopping }

CoarseGrainedExecutorBackend 收到停止自身或关闭受管理 executor 的通知时启用。

默认值：`false`

RPC 端点 CoarseGrainedExecutorBackend 收到远程 RPC 端点已断开连接的通知时使用。

### Executor { #executor }

这是由 CoarseGrainedExecutorBackend 独占管理的唯一粗粒度 [Executor](Executor.md)。CoarseGrainedExecutorBackend 将来自 driver 的任务启动和杀死请求转发给它。

CoarseGrainedExecutorBackend [向 `CoarseGrainedSchedulerBackend` 注册](#RegisteredExecutor)之后初始化；CoarseGrainedExecutorBackend 被要求关闭时停止。
-->

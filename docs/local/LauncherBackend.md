# LauncherBackend { #LauncherBackend }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`LauncherBackend` 是[启动器后端](#implementations)的[抽象](#contract)，可以 FIXME。

<span id="contract"></span>

**LauncherBackend 契约（仅抽象方法）**

<table markdown="1">
<tr markdown="1">
<th markdown="span">方法</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

conf

</td>
<td markdown="block">

<span id="conf"></span>

```scala
conf: SparkConf
```

[SparkConf](../SparkConf.md)

仅在调用 `LauncherBackend` 的 [connect](#connect) 时使用（用于读取配置属性 [spark.launcher.port](../configuration-properties.md) 和 [spark.launcher.secret](../configuration-properties.md)）

</td>
</tr>
<tr markdown="1">
<td markdown="block">

onStopRequest

</td>
<td markdown="block">

<span id="onStopRequest"></span>

```scala
onStopRequest(): Unit
```

处理停止请求（尽可能优雅地停止 Spark 应用程序）

仅在调用 `LauncherBackend` 的 [fireStopRequest](#fireStopRequest) 时使用

</td>
</tr>
</table>

<span id="creating-instance"></span>
创建 `LauncherBackend` 不需要任何参数。

!!! note

    `LauncherBackend` 是 Scala 抽象类，不能直接[创建](#creating-instance)，只能通过[具体的 LauncherBackend](#implementations) 间接创建。

<span id="internal-registries"></span>

**LauncherBackend 的内部属性（如注册表、计数器和标志）**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

_isConnected

</td>
<td markdown="block">

<span id="_isConnected"></span><span id="isConnected"></span> 表示是否……FIXME 的标志（`true` 为是，`false` 为否）

默认值：`false`

以下情况会使用：

* [连接](#connect)成功后，设为 `true`
* `BackendConnection` 关闭时，设为 `false`
* 调用 `LauncherBackend` 的 [setAppId](#setAppId) 和 [setState](#setState) 时（只有已连接才发送消息）
* Spark on YARN 的 `Client` 提交应用程序后，决定是否继续监控该应用程序时（`run`）

</td>
</tr>
<tr markdown="1">
<td markdown="block">

clientThread

</td>
<td markdown="block">

<span id="clientThread"></span> Java 的 [java.lang.Thread](https://docs.oracle.com/javase/8/docs/api/java/lang/Thread.html)

以下情况会使用：

* [连接](#connect)时，如果启动器的端口和密钥都已设置，就创建并启动该线程，用于处理来自启动器的消息
* [关闭](#close)时，等待该线程结束

</td>
</tr>
<tr markdown="1">
<td markdown="block">

connection

</td>
<td markdown="block">

<span id="connection"></span> `BackendConnection`

以下情况会使用：

* [连接](#connect)时，如果启动器的端口和密钥都已设置，就创建该连接
* [关闭](#close)时关闭
* 调用 `LauncherBackend` 的 [setAppId](#setAppId) 和 [setState](#setState) 时，用于发送消息

</td>
</tr>
<tr markdown="1">
<td markdown="block">

lastState

</td>
<td markdown="block">

<span id="lastState"></span> `SparkAppHandle.State`

调用 `LauncherBackend` 的 [setState](#setState) 时使用，避免重复发送相同的状态

</td>
</tr>
</table>

<span id="implementations"></span>
以下组件会（以匿名类的形式）[创建](#creating-instance) `LauncherBackend`：

* Spark on YARN 的 Client

* Spark local 的 [LocalSchedulerBackend](LocalSchedulerBackend.md)

* Spark on Mesos 的 MesosCoarseGrainedSchedulerBackend

* Spark Standalone 的 StandaloneSchedulerBackend

## 关闭：`close` 方法 { #close }

```scala
close(): Unit
```

`close`……FIXME

!!! note

    以下情况会使用 `close`：

    * 停止 [LocalSchedulerBackend](LocalSchedulerBackend.md) 时
    * 停止 Spark Standalone 的 `StandaloneSchedulerBackend` 时
    * 停止 Spark on YARN 的 `Client` 时

## 连接：`connect` 方法 { #connect }

```scala
connect(): Unit
```

`connect`……FIXME

!!! note

    以下情况会使用 `connect`：

    * （在 `client` 部署模式下）调用 Spark Standalone 的 `StandaloneSchedulerBackend` 的 start 时

    * [创建](LocalSchedulerBackend.md) Spark local 的 `LocalSchedulerBackend` 时

    * （在 `client` 部署模式下）调用 Spark on Mesos 的 `MesosCoarseGrainedSchedulerBackend` 的 start 时

    * 请求 Spark on YARN 的 `Client` 提交 Spark 应用程序时

## `fireStopRequest` 内部方法 { #fireStopRequest }

```scala
fireStopRequest(): Unit
```

`fireStopRequest`……FIXME

!!! note

    仅在请求 `BackendConnection` 处理 `Stop` 消息时使用 `fireStopRequest`。

## 处理与调度后端断开连接：`onDisconnected` 方法 { #onDisconnected }

```scala
onDisconnected(): Unit
```

`onDisconnected` 默认不执行任何操作，[具体实现类](#implementations)应重写该方法。

!!! note

    `BackendConnection` 关闭时使用 `onDisconnected`。

## `setAppId` 方法 { #setAppId }

```scala
setAppId(appId: String): Unit
```

`setAppId`……FIXME

!!! note

    以下情况会使用 `setAppId`：

    * 启动 [LocalSchedulerBackend](LocalSchedulerBackend.md) 时
    * Spark Standalone 的 `StandaloneSchedulerBackend` 连接到 master，并取得应用程序 ID 时（`connected`）
    * Spark on YARN 的 `Client` 提交应用程序时（`submitApplication`）

## `setState` 方法 { #setState }

```scala
setState(state: SparkAppHandle.State): Unit
```

`setState`……FIXME

!!! note

    以下情况会使用 `setState`：

    * 启动和停止 [LocalSchedulerBackend](LocalSchedulerBackend.md) 时
    * 启动和停止 Spark Standalone 的 `StandaloneSchedulerBackend` 时，以及应用程序被杀死时（`dead`）
    * Spark on YARN 的 `Client` 报告应用程序状态时（`reportLauncherState`），以及收到停止请求、但不直接杀死 YARN 应用程序时

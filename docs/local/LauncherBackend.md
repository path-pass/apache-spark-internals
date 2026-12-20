# LauncherBackend { #LauncherBackend }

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

以下情况会使用：……FIXME

</td>
</tr>
<tr markdown="1">
<td markdown="block">

clientThread

</td>
<td markdown="block">

<span id="clientThread"></span> Java 的 [java.lang.Thread](https://docs.oracle.com/javase/8/docs/api/java/lang/Thread.html)

以下情况会使用：……FIXME

</td>
</tr>
<tr markdown="1">
<td markdown="block">

connection

</td>
<td markdown="block">

<span id="connection"></span> `BackendConnection`

以下情况会使用：……FIXME

</td>
</tr>
<tr markdown="1">
<td markdown="block">

lastState

</td>
<td markdown="block">

<span id="lastState"></span> `SparkAppHandle.State`

以下情况会使用：……FIXME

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

    以下情况会使用 `close`：……FIXME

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

    以下情况会使用 `onDisconnected`：……FIXME

## `setAppId` 方法 { #setAppId }

```scala
setAppId(appId: String): Unit
```

`setAppId`……FIXME

!!! note

    以下情况会使用 `setAppId`：……FIXME

## `setState` 方法 { #setState }

```scala
setState(state: SparkAppHandle.State): Unit
```

`setState`……FIXME

!!! note

    以下情况会使用 `setState`：……FIXME

== [[LauncherBackend]] LauncherBackend

`LauncherBackend` 是<<implementations, 启动器后端>>的<<contract, 抽象>>，可以<<FIXME, FIXME>>。

[[contract]]
.LauncherBackend 契约（仅抽象方法）
[cols="1m,3",options="header",width="100%"]
|===
| 方法
| 说明

| conf
a| [[conf]]

[source, scala]
----
conf: SparkConf
----

SparkConf.md[]

仅在调用 `LauncherBackend` 的 <<connect, connect>> 时使用（用于读取配置属性 configuration-properties.md#spark.launcher.port[spark.launcher.port] 和 configuration-properties.md#spark.launcher.secret[spark.launcher.secret]）

| onStopRequest
a| [[onStopRequest]]

[source, scala]
----
onStopRequest(): Unit
----

处理停止请求（尽可能优雅地停止 Spark 应用程序）

仅在调用 `LauncherBackend` 的 <<fireStopRequest, fireStopRequest>> 时使用

|===

[[creating-instance]]
创建 `LauncherBackend` 不需要任何参数。

NOTE: `LauncherBackend` 是 Scala 抽象类，不能直接<<creating-instance, 创建>>，只能通过<<implementations, 具体的 LauncherBackend>> 间接创建。

[[internal-registries]]
.LauncherBackend 的内部属性（如注册表、计数器和标志）
[cols="1m,3",options="header",width="100%"]
|===
| 名称
| 说明

| _isConnected
a| [[_isConnected]][[isConnected]] 表示是否……FIXME 的标志（`true` 为是，`false` 为否）

默认值：`false`

以下情况会使用：……FIXME

| clientThread
a| [[clientThread]] Java 的 [java.lang.Thread](https://docs.oracle.com/javase/8/docs/api/java/lang/Thread.html)

以下情况会使用：……FIXME

| connection
a| [[connection]] `BackendConnection`

以下情况会使用：……FIXME

| lastState
a| [[lastState]] `SparkAppHandle.State`

以下情况会使用：……FIXME

|===

[[implementations]]
以下组件会（以匿名类的形式）<<creating-instance, 创建>> `LauncherBackend`：

* Spark on YARN 的 <<yarn/spark-yarn-client.md#launcherBackend, Client>>

* Spark local 的 <<local/spark-LocalSchedulerBackend.md#launcherBackend, LocalSchedulerBackend>>

* Spark on Mesos 的 <<spark-mesos/spark-mesos-MesosCoarseGrainedSchedulerBackend.md#launcherBackend, MesosCoarseGrainedSchedulerBackend>>

* Spark Standalone 的 <<spark-standalone-StandaloneSchedulerBackend.md#launcherBackend, StandaloneSchedulerBackend>>

=== [[close]] 关闭：`close` 方法

[source, scala]
----
close(): Unit
----

`close`……FIXME

NOTE: 以下情况会使用 `close`：……FIXME

=== [[connect]] 连接：`connect` 方法

[source, scala]
----
connect(): Unit
----

`connect`……FIXME

[NOTE]
====
以下情况会使用 `connect`：

* （在 `client` 部署模式下）调用 Spark Standalone 的 `StandaloneSchedulerBackend` 的 <<spark-standalone-StandaloneSchedulerBackend.md#start, start>> 时

* <<local/spark-LocalSchedulerBackend.md#, 创建>> Spark local 的 `LocalSchedulerBackend` 时

* （在 `client` 部署模式下）调用 Spark on Mesos 的 `MesosCoarseGrainedSchedulerBackend` 的 <<spark-mesos/spark-mesos-MesosCoarseGrainedSchedulerBackend.md#start, start>> 时

* 请求 Spark on YARN 的 `Client` <<yarn/spark-yarn-client.md#submitApplication, 提交 Spark 应用程序>>时 { #spark-on-yarns-client-is-requested-to }
====

=== [[fireStopRequest]] `fireStopRequest` 内部方法

[source, scala]
----
fireStopRequest(): Unit
----

`fireStopRequest`……FIXME

NOTE: 仅在请求 `BackendConnection` 处理 `Stop` 消息时使用 `fireStopRequest`。

=== [[onDisconnected]] 处理与调度后端断开连接：`onDisconnected` 方法

[source, scala]
----
onDisconnected(): Unit
----

`onDisconnected` 默认不执行任何操作，<<implementations, 具体实现类>>应重写该方法。

NOTE: 以下情况会使用 `onDisconnected`：……FIXME

=== [[setAppId]] `setAppId` 方法

[source, scala]
----
setAppId(appId: String): Unit
----

`setAppId`……FIXME

NOTE: 以下情况会使用 `setAppId`：……FIXME

=== [[setState]] `setState` 方法

[source, scala]
----
setState(state: SparkAppHandle.State): Unit
----

`setState`……FIXME

NOTE: 以下情况会使用 `setState`：……FIXME

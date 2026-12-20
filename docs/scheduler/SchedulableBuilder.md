== [[SchedulableBuilder]] SchedulableBuilder 契约：可调度池的构建器

`SchedulableBuilder` 是 <<implementations, 可调度实体构建器>> 的 <<contract, 抽象>>。这些构建器管理一个 <<rootPool, 由 Schedulable 组成的根池>>，负责 <<buildPools, 构建池>> 以及 <<addTaskSetManager, 向池注册新的 Schedulable>>。

`SchedulableBuilder` 是一个 `private[spark]` 的 Scala 特质，只由 Spark 的默认调度器 scheduler:TaskSchedulerImpl.md[TaskSchedulerImpl] 使用。调用 `TaskSchedulerImpl` 的 scheduler:TaskSchedulerImpl.md#initialize[initialize] 时，它会根据配置属性 configuration-properties.md#spark.scheduler.mode[spark.scheduler.mode]（默认值：`FIFO`）选择一个 <<implementations, 可用的可调度实体构建器>>。

[[contract]]
.SchedulableBuilder 契约
[cols="1m,3",options="header",width="100%"]
|===
| 方法
| 说明

| addTaskSetManager
a| [[addTaskSetManager]]

[source, scala]
----
addTaskSetManager(manager: Schedulable, properties: Properties): Unit
----

向 <<rootPool, rootPool>> 注册一个新的 <<spark-scheduler-Schedulable.md#, Schedulable>>

仅在请求 `TaskSchedulerImpl` scheduler:TaskSchedulerImpl.md#submitTasks[提交 TaskSet 中的任务以供执行] 时使用。此时，`TaskSchedulerImpl` 会为该 `TaskSet` 注册一个新的 scheduler:TaskSetManager.md[TaskSetManager]。

| buildPools
a| [[buildPools]]

[source, scala]
----
buildPools(): Unit
----

构建一棵由 <<spark-scheduler-Pool.md#, Schedulable 池>> 组成的树

仅在调用 `TaskSchedulerImpl` 的 scheduler:TaskSchedulerImpl.md#initialize[initialize] 时使用。初始化过程中，`TaskSchedulerImpl` 会根据配置属性 configuration-properties.md#spark.scheduler.mode[spark.scheduler.mode] 创建 scheduler:TaskSchedulerImpl.md#schedulableBuilder[SchedulableBuilder]。

| rootPool
a| [[rootPool]]

[source, scala]
----
rootPool: Pool
----

由 Schedulable 组成的根 <<spark-scheduler-Pool.md#, 池>>，即顶层池

以下情况会使用：

* 调用 `FIFOSchedulableBuilder` 的 <<spark-scheduler-FIFOSchedulableBuilder.md#addTaskSetManager, addTaskSetManager>> 时

* 调用 `FairSchedulableBuilder` 的 <<spark-scheduler-FairSchedulableBuilder.md#buildDefaultPool, buildDefaultPool>>、<<spark-scheduler-FairSchedulableBuilder.md#buildFairSchedulerPool, buildFairSchedulerPool>> 和 <<spark-scheduler-FairSchedulableBuilder.md#addTaskSetManager, addTaskSetManager>> 时

|===

[[implementations]]
.SchedulableBuilders
[cols="1,3",options="header",width="100%"]
|===
| SchedulableBuilder
| 说明

| <<spark-scheduler-FairSchedulableBuilder.md#, FairSchedulableBuilder>>
| [[FairSchedulableBuilder]] 配置属性 configuration-properties.md#spark.scheduler.mode[spark.scheduler.mode] 为 `FAIR` 时使用

| <<spark-scheduler-FIFOSchedulableBuilder.md#, FIFOSchedulableBuilder>>
| [[FIFOSchedulableBuilder]] 默认的 `SchedulableBuilder`，在配置属性 configuration-properties.md#spark.scheduler.mode[spark.scheduler.mode] 为 `FIFO`（默认值）时使用

|===

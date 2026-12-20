== [[Schedulable]] Schedulable 契约：可调度实体

`Schedulable` 是 <<implementations, 可调度实体>> 的 <<contract, 抽象>>，它管理 <<schedulableQueue, schedulableQueue>>，并且可以执行 <<getSortedTaskSetQueue, getSortedTaskSetQueue>>。

[[contract]]
.Schedulable 契约
[cols="1m,3",options="header",width="100%"]
|===
| 方法
| 说明

| addSchedulable
a| [[addSchedulable]]

[source, scala]
----
addSchedulable(schedulable: Schedulable): Unit
----

注册一个 <<spark-scheduler-Schedulable.md#, Schedulable>>

以下情况会使用：

* 调用 `FIFOSchedulableBuilder` 的 <<spark-scheduler-FIFOSchedulableBuilder.md#addTaskSetManager, addTaskSetManager>> 时

* 调用 `FairSchedulableBuilder` 的 <<spark-scheduler-FairSchedulableBuilder.md#buildDefaultPool, buildDefaultPool>>、<<spark-scheduler-FairSchedulableBuilder.md#buildFairSchedulerPool, buildFairSchedulerPool>> 和 <<spark-scheduler-FairSchedulableBuilder.md#addTaskSetManager, addTaskSetManager>> 时

| checkSpeculatableTasks
a| [[checkSpeculatableTasks]]

[source, scala]
----
checkSpeculatableTasks(minTimeToSpeculation: Int): Boolean
----

以下情况会使用：……FIXME

| executorLost
a| [[executorLost]]

[source, scala]
----
executorLost(
  executorId: String,
  host: String,
  reason: ExecutorLossReason): Unit
----

处理 executor 丢失事件

以下情况会使用：

* 请求 `Pool` <<spark-scheduler-Pool.md#executorLost, 处理 executor 丢失事件>> 时

* 调用 `TaskSchedulerImpl` 的 scheduler:TaskSchedulerImpl.md#removeExecutor[removeExecutor] 时

| getSchedulableByName
a| [[getSchedulableByName]]

[source, scala]
----
getSchedulableByName(name: String): Schedulable
----

按名称查找 <<spark-scheduler-Schedulable.md#, Schedulable>>

以下情况会使用：……FIXME

| getSortedTaskSetQueue
a| [[getSortedTaskSetQueue]]

[source, scala]
----
getSortedTaskSetQueue: ArrayBuffer[TaskSetManager]
----

构建一个按 <<priority, priority>> 排序的 scheduler:TaskSetManager.md[TaskSetManager] 集合

以下情况会使用：

* 递归调用 `Pool` 的 <<spark-scheduler-Pool.md#getSortedTaskSetQueue, getSortedTaskSetQueue>> 时

* 调用 `TaskSchedulerImpl` 的 scheduler:TaskSchedulerImpl.md#resourceOffers[resourceOffers] 时

| minShare
a| [[minShare]]

[source, scala]
----
minShare: Int
----

以下情况会使用：……FIXME

| name
a| [[name]]

[source, scala]
----
name: String
----

以下情况会使用：……FIXME

| parent
a| [[parent]]

[source, scala]
----
parent: Pool
----

以下情况会使用：……FIXME

| priority
a| [[priority]]

[source, scala]
----
priority: Int
----

以下情况会使用：……FIXME

| removeSchedulable
a| [[removeSchedulable]]

[source, scala]
----
removeSchedulable(schedulable: Schedulable): Unit
----

以下情况会使用：……FIXME

| runningTasks
a| [[runningTasks]]

[source, scala]
----
runningTasks: Int
----

以下情况会使用：……FIXME

| schedulableQueue
a| [[schedulableQueue]]

[source, scala]
----
schedulableQueue: ConcurrentLinkedQueue[Schedulable]
----

<<spark-scheduler-Schedulable.md#, Schedulable>> 的队列，类型为 [ConcurrentLinkedQueue](https://docs.oracle.com/javase/8/docs/api/java/util/concurrent/ConcurrentLinkedQueue.html)

以下情况会使用：

* 调用 `SparkContext` 的 SparkContext.md#getAllPools[getAllPools] 时

* 调用 `Pool` 的 <<spark-scheduler-Pool.md#addSchedulable, addSchedulable>>、<<spark-scheduler-Pool.md#removeSchedulable, removeSchedulable>>、<<spark-scheduler-Pool.md#getSchedulableByName, getSchedulableByName>>、<<spark-scheduler-Pool.md#executorLost, executorLost>>、<<spark-scheduler-Pool.md#checkSpeculatableTasks, checkSpeculatableTasks>> 和 <<spark-scheduler-Pool.md#getSortedTaskSetQueue, getSortedTaskSetQueue>> 时

| schedulingMode
a| [[schedulingMode]]

[source, scala]
----
schedulingMode: SchedulingMode
----

<<spark-scheduler-SchedulingMode.md#, SchedulingMode>>

以下情况会使用：

* <<spark-scheduler-Pool.md#taskSetSchedulingAlgorithm, 创建>> `Pool` 时

* 请求 Web UI 的 `PoolTable` 渲染显示调度池的页面（`poolRow`）时

| stageId
a| [[stageId]]

[source, scala]
----
stageId: Int
----

以下情况会使用：……FIXME

| weight
a| [[weight]]

[source, scala]
----
weight: Int
----

以下情况会使用：……FIXME

|===

[[implementations]]
.Schedulables
[cols="1,3",options="header",width="100%"]
|===
| Schedulable
| 说明

| <<spark-scheduler-Pool.md#, Pool>>
| [[Pool]] 由 <<spark-scheduler-Schedulable.md#, Schedulable>> 组成的池，即用于给任务集排定优先级的递归数据结构

| scheduler:TaskSetManager.md[TaskSetManager]
| [[TaskSetManager]] 管理 scheduler:TaskSet.md[TaskSet] 中任务的调度

|===

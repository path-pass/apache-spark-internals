# Schedulable 契约：可调度实体 { #Schedulable }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`Schedulable` 是[可调度实体](#implementations)的[抽象](#contract)，它管理 [schedulableQueue](#schedulableQueue)，并且可以执行 [getSortedTaskSetQueue](#getSortedTaskSetQueue)。

<span id="contract"></span>

**Schedulable 契约**

<table markdown="1">
<tr markdown="1">
<th markdown="span">方法</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

addSchedulable

</td>
<td markdown="block">

<span id="addSchedulable"></span>

```scala
addSchedulable(schedulable: Schedulable): Unit
```

注册一个 [Schedulable](#)

以下情况会使用：

* 调用 `FIFOSchedulableBuilder` 的 [addTaskSetManager](FIFOSchedulableBuilder.md) 时

* 调用 `FairSchedulableBuilder` 的 [buildDefaultPool](FairSchedulableBuilder.md#buildDefaultPool)、[buildFairSchedulerPool](FairSchedulableBuilder.md#buildFairSchedulerPool) 和 [addTaskSetManager](FairSchedulableBuilder.md#addTaskSetManager) 时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

checkSpeculatableTasks

</td>
<td markdown="block">

<span id="checkSpeculatableTasks"></span>

```scala
checkSpeculatableTasks(minTimeToSpeculation: Int): Boolean
```

以下情况会使用：

* 调用 `TaskSchedulerImpl` 的 [checkSpeculatableTasks](TaskSchedulerImpl.md#checkSpeculatableTasks) 时
* `Pool` 递归检查其中的 `Schedulable` 时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

executorLost

</td>
<td markdown="block">

<span id="executorLost"></span>

```scala
executorLost(
  executorId: String,
  host: String,
  reason: ExecutorLossReason): Unit
```

处理 executor 丢失事件

以下情况会使用：

* 请求 `Pool` [处理 executor 丢失事件](Pool.md)时

* 调用 `TaskSchedulerImpl` 的 [removeExecutor](TaskSchedulerImpl.md#removeExecutor) 时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

getSchedulableByName

</td>
<td markdown="block">

<span id="getSchedulableByName"></span>

```scala
getSchedulableByName(name: String): Schedulable
```

按名称查找 [Schedulable](#)

以下情况会使用：

* 调用 `FairSchedulableBuilder` 的 [buildDefaultPool](FairSchedulableBuilder.md#buildDefaultPool) 和 [addTaskSetManager](FairSchedulableBuilder.md#addTaskSetManager) 时
* `Pool` 递归[按名称查找](Pool.md#getSchedulableByName)时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

getSortedTaskSetQueue

</td>
<td markdown="block">

<span id="getSortedTaskSetQueue"></span>

```scala
getSortedTaskSetQueue: ArrayBuffer[TaskSetManager]
```

构建一个按 [priority](#priority) 排序的 [TaskSetManager](TaskSetManager.md) 集合

以下情况会使用：

* 递归调用 `Pool` 的 [getSortedTaskSetQueue](Pool.md#getSortedTaskSetQueue) 时

* 调用 `TaskSchedulerImpl` 的 [resourceOffers](TaskSchedulerImpl.md#resourceOffers) 时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

minShare

</td>
<td markdown="block">

<span id="minShare"></span>

```scala
minShare: Int
```

以下情况会使用：

* `FairSchedulingAlgorithm` 比较两个 `Schedulable` 时
* 请求 Web UI 的 `PoolTable` 渲染显示调度池的页面（`poolRow`）时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

name

</td>
<td markdown="block">

<span id="name"></span>

```scala
name: String
```

以下情况会使用：

* `FairSchedulingAlgorithm` 比较两个 `Schedulable` 时（其他条件都相同时，按名称排序）
* 调用 `Pool` 的 [addSchedulable](Pool.md#addSchedulable) 和 [removeSchedulable](Pool.md#removeSchedulable) 时
* Web UI 的 [AllStagesPage](../webui/AllStagesPage.md) 查找各调度池的状态时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

parent

</td>
<td markdown="block">

<span id="parent"></span>

```scala
parent: Pool
```

以下情况会使用：

* `Pool` [注册一个 Schedulable](Pool.md#addSchedulable) 时（设置 `parent`）
* 向上级调度池逐级更新[正在运行的任务数](#runningTasks)时
* [任务集完成](TaskSchedulerImpl.md#taskSetFinished)后，从所在的调度池中移除 `TaskSetManager` 时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

priority

</td>
<td markdown="block">

<span id="priority"></span>

```scala
priority: Int
```

`FIFOSchedulingAlgorithm` 比较两个 `Schedulable` 时使用，数值较小的优先

</td>
</tr>
<tr markdown="1">
<td markdown="block">

removeSchedulable

</td>
<td markdown="block">

<span id="removeSchedulable"></span>

```scala
removeSchedulable(schedulable: Schedulable): Unit
```

调用 `TaskSchedulerImpl` 的 [taskSetFinished](TaskSchedulerImpl.md#taskSetFinished) 时使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

runningTasks

</td>
<td markdown="block">

<span id="runningTasks"></span>

```scala
runningTasks: Int
```

以下情况会使用：

* `FairSchedulingAlgorithm` 比较两个 `Schedulable` 时
* [TaskSetManager](TaskSetManager.md) 判断任务集是否可以结束时（`maybeFinishTaskSet`）
* 请求 Web UI 的 `PoolTable` 渲染显示调度池的页面（`poolRow`）时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

schedulableQueue

</td>
<td markdown="block">

<span id="schedulableQueue"></span>

```scala
schedulableQueue: ConcurrentLinkedQueue[Schedulable]
```

[Schedulable](#) 的队列，类型为 [ConcurrentLinkedQueue](https://docs.oracle.com/javase/8/docs/api/java/util/concurrent/ConcurrentLinkedQueue.html)

以下情况会使用：

* 调用 `SparkContext` 的 [getAllPools](../SparkContext.md) 时

* 调用 `Pool` 的 [addSchedulable](Pool.md#addSchedulable)、[removeSchedulable](Pool.md#removeSchedulable)、[getSchedulableByName](Pool.md#getSchedulableByName)、[executorLost](Pool.md)、[checkSpeculatableTasks](Pool.md) 和 [getSortedTaskSetQueue](Pool.md#getSortedTaskSetQueue) 时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

schedulingMode

</td>
<td markdown="block">

<span id="schedulingMode"></span>

```scala
schedulingMode: SchedulingMode
```

[SchedulingMode](SchedulingMode.md)

以下情况会使用：

* [创建](Pool.md#taskSetSchedulingAlgorithm) `Pool` 时

* 请求 Web UI 的 `PoolTable` 渲染显示调度池的页面（`poolRow`）时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

stageId

</td>
<td markdown="block">

<span id="stageId"></span>

```scala
stageId: Int
```

`FIFOSchedulingAlgorithm` 比较两个 `Schedulable` 时使用：[priority](#priority) 相同时，数值较小的优先

</td>
</tr>
<tr markdown="1">
<td markdown="block">

weight

</td>
<td markdown="block">

<span id="weight"></span>

```scala
weight: Int
```

以下情况会使用：

* `FairSchedulingAlgorithm` 比较两个 `Schedulable` 时
* 请求 Web UI 的 `PoolTable` 渲染显示调度池的页面（`poolRow`）时

</td>
</tr>
</table>

<span id="implementations"></span>

**Schedulables**

| Schedulable | 说明 |
|---|---|
| [Pool](Pool.md) | <span id="Pool"></span> 由 [Schedulable](#) 组成的池，即用于给任务集排定优先级的递归数据结构 |
| [TaskSetManager](TaskSetManager.md) | <span id="TaskSetManager"></span> 管理 [TaskSet](TaskSet.md) 中任务的调度 |

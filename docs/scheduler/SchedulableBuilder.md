# SchedulableBuilder 契约：可调度池的构建器 { #SchedulableBuilder }

`SchedulableBuilder` 是[可调度实体构建器](#implementations)的[抽象](#contract)。这些构建器管理一个[由 Schedulable 组成的根池](#rootPool)，负责[构建池](#buildPools)以及[向池注册新的 Schedulable](#addTaskSetManager)。

`SchedulableBuilder` 是一个 `private[spark]` 的 Scala 特质，只由 Spark 的默认调度器 [TaskSchedulerImpl](TaskSchedulerImpl.md) 使用。调用 `TaskSchedulerImpl` 的 [initialize](TaskSchedulerImpl.md#initialize) 时，它会根据配置属性 [spark.scheduler.mode](../configuration-properties.md)（默认值：`FIFO`）选择一个[可用的可调度实体构建器](#implementations)。

<span id="contract"></span>

**SchedulableBuilder 契约**

<table markdown="1">
<tr markdown="1">
<th markdown="span">方法</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

addTaskSetManager

</td>
<td markdown="block">

<span id="addTaskSetManager"></span>

```scala
addTaskSetManager(manager: Schedulable, properties: Properties): Unit
```

向 [rootPool](#rootPool) 注册一个新的 [Schedulable](Schedulable.md)

仅在请求 `TaskSchedulerImpl` [提交 TaskSet 中的任务以供执行](TaskSchedulerImpl.md#submitTasks)时使用。此时，`TaskSchedulerImpl` 会为该 `TaskSet` 注册一个新的 [TaskSetManager](TaskSetManager.md)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

buildPools

</td>
<td markdown="block">

<span id="buildPools"></span>

```scala
buildPools(): Unit
```

构建一棵由 [Schedulable 池](Pool.md)组成的树

仅在调用 `TaskSchedulerImpl` 的 [initialize](TaskSchedulerImpl.md#initialize) 时使用。初始化过程中，`TaskSchedulerImpl` 会根据配置属性 [spark.scheduler.mode](../configuration-properties.md) 创建 [SchedulableBuilder](TaskSchedulerImpl.md)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

rootPool

</td>
<td markdown="block">

<span id="rootPool"></span>

```scala
rootPool: Pool
```

由 Schedulable 组成的根[池](Pool.md)，即顶层池

以下情况会使用：

* 调用 `FIFOSchedulableBuilder` 的 [addTaskSetManager](FIFOSchedulableBuilder.md) 时

* 调用 `FairSchedulableBuilder` 的 [buildDefaultPool](FairSchedulableBuilder.md#buildDefaultPool)、[buildFairSchedulerPool](FairSchedulableBuilder.md#buildFairSchedulerPool) 和 [addTaskSetManager](FairSchedulableBuilder.md#addTaskSetManager) 时

</td>
</tr>
</table>

<span id="implementations"></span>

**SchedulableBuilders**

| SchedulableBuilder | 说明 |
|---|---|
| [FairSchedulableBuilder](FairSchedulableBuilder.md) | <span id="FairSchedulableBuilder"></span> 配置属性 [spark.scheduler.mode](../configuration-properties.md) 为 `FAIR` 时使用 |
| [FIFOSchedulableBuilder](FIFOSchedulableBuilder.md) | <span id="FIFOSchedulableBuilder"></span> 默认的 `SchedulableBuilder`，在配置属性 [spark.scheduler.mode](../configuration-properties.md) 为 `FIFO`（默认值）时使用 |

# 可调度池 { #Pool }

`Pool` 是一个 [Schedulable](Schedulable.md) 实体，表示由 [TaskSetManager](TaskSetManager.md) 组成的树，即它包含一组 `TaskSetManagers`，或者一组包含这些 `TaskSetManagers` 的 `Pools`。

`Pool` 有一个必填的名称、一个[调度模式](SchedulingMode.md)，以及初始的 `minShare` 和 `weight`，这些都在创建时定义。

!!! note

    [初始化 TaskSchedulerImpl](TaskSchedulerImpl.md#initialize) 时会创建一个 `Pool` 实例。

!!! note

    [TaskScheduler 契约](TaskScheduler.md#contract)和 [Schedulable 契约](Schedulable.md#contract)都要求其实体具有 `Pool` 类型的 `rootPool`。

## `increaseRunningTasks` 方法 { #increaseRunningTasks }

!!! caution

    FIXME

## `decreaseRunningTasks` 方法 { #decreaseRunningTasks }

!!! caution

    FIXME

## `taskSetSchedulingAlgorithm` 属性 { #taskSetSchedulingAlgorithm }

`Pool` 根据创建 `Pool` 对象时传入的[调度模式](SchedulingMode.md)选择 [SchedulingAlgorithm](#SchedulingAlgorithm)，并设置 `taskSetSchedulingAlgorithm`：

* FIFO 调度模式使用 [FIFOSchedulingAlgorithm](#FIFOSchedulingAlgorithm)。
* FAIR 调度模式使用 [FairSchedulingAlgorithm](#FairSchedulingAlgorithm)。

如果传入了不支持的调度模式，会抛出 `IllegalArgumentException`：

```
Unsupported spark.scheduler.mode: [schedulingMode]
```

!!! tip

    关于调度模式，请阅读 [SchedulingMode](SchedulingMode.md)。

!!! note

    [getSortedTaskSetQueue](#getSortedTaskSetQueue) 中会使用 `taskSetSchedulingAlgorithm`。

## 获取排序后的 TaskSetManager：`getSortedTaskSetQueue` 方法 { #getSortedTaskSetQueue }

!!! note

    `getSortedTaskSetQueue` 是 [Schedulable 契约](Schedulable.md#contract)的一部分。

`getSortedTaskSetQueue` 使用内部 [taskSetSchedulingAlgorithm](#taskSetSchedulingAlgorithm) 提供的 [SchedulingAlgorithm](#SchedulingAlgorithm)，对 [schedulableQueue](Schedulable.md#contract) 队列中的所有 [Schedulable](Schedulable.md) 排序。

!!! note

    [`TaskSchedulerImpl` 处理 executor 资源 offer](TaskSchedulerImpl.md#resourceOffers) 时会调用它。

## 按名称查找 Schedulable：`schedulableNameToSchedulable` 注册表 { #schedulableNameToSchedulable }

```scala
schedulableNameToSchedulable = new ConcurrentHashMap[String, Schedulable]
```

`schedulableNameToSchedulable` 是名称到 [Schedulable](Schedulable.md) 对象的映射表。

除了在 [Schedulable 契约](Schedulable.md#contract)的 `addSchedulable`、`removeSchedulable`、`getSchedulableByName` 等维护方法中使用外，它只在 [SparkContext.getPoolForName](../SparkContext.md) 中使用。

## `addSchedulable` 方法 { #addSchedulable }

!!! note

    `addSchedulable` 是 [Schedulable 契约](Schedulable.md#contract)的一部分。

`addSchedulable` 把 `Schedulable` 加入 [schedulableQueue](Schedulable.md#contract) 和 [schedulableNameToSchedulable](#schedulableNameToSchedulable)。

更重要的是，它会把该 `Schedulable` 实体的 [parent](Schedulable.md#contract) 设为当前 Pool。

## `removeSchedulable` 方法 { #removeSchedulable }

!!! note

    `removeSchedulable` 是 [Schedulable 契约](Schedulable.md#contract)的一部分。

`removeSchedulable` 从 [schedulableQueue](Schedulable.md#contract) 和 [schedulableNameToSchedulable](#schedulableNameToSchedulable) 中移除 `Schedulable`。

!!! note

    `removeSchedulable` 是 [`addSchedulable` 方法](#addSchedulable)的逆操作。

## SchedulingAlgorithm { #SchedulingAlgorithm }

`SchedulingAlgorithm` 是对 [Schedulable](Schedulable.md) 进行排序的算法接口。

目前有两种 `SchedulingAlgorithms`：

* FIFO 调度模式使用 [FIFOSchedulingAlgorithm](#FIFOSchedulingAlgorithm)。
* FAIR 调度模式使用 [FairSchedulingAlgorithm](#FairSchedulingAlgorithm)。

### FIFOSchedulingAlgorithm { #FIFOSchedulingAlgorithm }

`FIFOSchedulingAlgorithm` 是一种调度算法，先按 `priority` 比较 `Schedulables`，相等时再按 `stageId` 比较。

!!! note

    `priority` 和 `stageId` 是 [Schedulable 契约](Schedulable.md#contract)的一部分。

!!! caution

    FIXME _一图胜千言。_ 怎样用图来表示这个算法？

### FairSchedulingAlgorithm { #FairSchedulingAlgorithm }

`FairSchedulingAlgorithm` 是一种调度算法，按 `minShare`、`runningTasks` 和 `weight` 比较 `Schedulables`。

!!! note

    `minShare`、`runningTasks` 和 `weight` 是 [Schedulable 契约](Schedulable.md#contract)的一部分。

**FairSchedulingAlgorithm**

![](../images/spark-pool-FairSchedulingAlgorithm.png)

对每个输入的 `Schedulable`，`minShareRatio` 等于 `runningTasks` 除以 `minShare`（`minShare` 至少取 `1`），`taskToWeightRatio` 等于 `runningTasks` 除以 `weight`。

## 按名称查找 Schedulable：`getSchedulableByName` 方法 { #getSchedulableByName }

```scala
getSchedulableByName(schedulableName: String): Schedulable
```

!!! note

    `getSchedulableByName` 是 [Schedulable 契约](Schedulable.md#getSchedulableByName)的一部分，用于按名称查找 [Schedulable](Schedulable.md)。

`getSchedulableByName`……FIXME

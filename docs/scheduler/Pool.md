== [[Pool]] 可调度池

`Pool` 是一个 scheduler:spark-scheduler-Schedulable.md[Schedulable] 实体，表示由 scheduler:TaskSetManager.md[TaskSetManager] 组成的树，即它包含一组 `TaskSetManagers`，或者一组包含这些 `TaskSetManagers` 的 `Pools`。

`Pool` 有一个必填的名称、一个 spark-scheduler-SchedulingMode.md[调度模式]，以及初始的 `minShare` 和 `weight`，这些都在创建时定义。

NOTE: scheduler:TaskSchedulerImpl.md#initialize[初始化 TaskSchedulerImpl] 时会创建一个 `Pool` 实例。

NOTE: scheduler:TaskScheduler.md#contract[TaskScheduler 契约] 和 spark-scheduler-Schedulable.md#contract[Schedulable 契约] 都要求其实体具有 `Pool` 类型的 `rootPool`。

=== [[increaseRunningTasks]] `increaseRunningTasks` 方法

CAUTION: FIXME

=== [[decreaseRunningTasks]] `decreaseRunningTasks` 方法

CAUTION: FIXME

=== [[taskSetSchedulingAlgorithm]] `taskSetSchedulingAlgorithm` 属性

`Pool` 根据创建 `Pool` 对象时传入的 spark-scheduler-SchedulingMode.md[调度模式] 选择 <<SchedulingAlgorithm, SchedulingAlgorithm>>，并设置 `taskSetSchedulingAlgorithm`：

* FIFO 调度模式使用 <<FIFOSchedulingAlgorithm, FIFOSchedulingAlgorithm>>。
* FAIR 调度模式使用 <<FairSchedulingAlgorithm, FairSchedulingAlgorithm>>。

如果传入了不支持的调度模式，会抛出 `IllegalArgumentException`：

```
Unsupported spark.scheduler.mode: [schedulingMode]
```

TIP: 关于调度模式，请阅读 spark-scheduler-SchedulingMode.md[SchedulingMode]。

NOTE: <<getSortedTaskSetQueue, getSortedTaskSetQueue>> 中会使用 `taskSetSchedulingAlgorithm`。

=== [[getSortedTaskSetQueue]] 获取排序后的 TaskSetManager：`getSortedTaskSetQueue` 方法

NOTE: `getSortedTaskSetQueue` 是 spark-scheduler-Schedulable.md#contract[Schedulable 契约] 的一部分。

`getSortedTaskSetQueue` 使用内部 <<taskSetSchedulingAlgorithm, taskSetSchedulingAlgorithm>> 提供的 <<SchedulingAlgorithm, SchedulingAlgorithm>>，对 spark-scheduler-Schedulable.md#contract[schedulableQueue] 队列中的所有 spark-scheduler-Schedulable.md[Schedulable] 排序。

NOTE: scheduler:TaskSchedulerImpl.md#resourceOffers[`TaskSchedulerImpl` 处理 executor 资源 offer] 时会调用它。

=== [[schedulableNameToSchedulable]] 按名称查找 Schedulable：`schedulableNameToSchedulable` 注册表

[source, scala]
----
schedulableNameToSchedulable = new ConcurrentHashMap[String, Schedulable]
----

`schedulableNameToSchedulable` 是名称到 spark-scheduler-Schedulable.md[Schedulable] 对象的映射表。

除了在 spark-scheduler-Schedulable.md#contract[Schedulable 契约] 的 `addSchedulable`、`removeSchedulable`、`getSchedulableByName` 等维护方法中使用外，它只在 SparkContext.md#getPoolForName[SparkContext.getPoolForName] 中使用。

=== [[addSchedulable]] `addSchedulable` 方法

NOTE: `addSchedulable` 是 spark-scheduler-Schedulable.md#contract[Schedulable 契约] 的一部分。

`addSchedulable` 把 `Schedulable` 加入 spark-scheduler-Schedulable.md#contract[schedulableQueue] 和 <<schedulableNameToSchedulable, schedulableNameToSchedulable>>。

更重要的是，它会把该 `Schedulable` 实体的 spark-scheduler-Schedulable.md#contract[parent] 设为当前 Pool。

=== [[removeSchedulable]] `removeSchedulable` 方法

NOTE: `removeSchedulable` 是 spark-scheduler-Schedulable.md#contract[Schedulable 契约] 的一部分。

`removeSchedulable` 从 spark-scheduler-Schedulable.md#contract[schedulableQueue] 和 <<schedulableNameToSchedulable, schedulableNameToSchedulable>> 中移除 `Schedulable`。

NOTE: `removeSchedulable` 是 <<addSchedulable, `addSchedulable` 方法>> 的逆操作。

=== [[SchedulingAlgorithm]] SchedulingAlgorithm

`SchedulingAlgorithm` 是对 spark-scheduler-Schedulable.md[Schedulable] 进行排序的算法接口。

目前有两种 `SchedulingAlgorithms`：

* FIFO 调度模式使用 <<FIFOSchedulingAlgorithm, FIFOSchedulingAlgorithm>>。
* FAIR 调度模式使用 <<FairSchedulingAlgorithm, FairSchedulingAlgorithm>>。

==== [[FIFOSchedulingAlgorithm]] FIFOSchedulingAlgorithm

`FIFOSchedulingAlgorithm` 是一种调度算法，先按 `priority` 比较 `Schedulables`，相等时再按 `stageId` 比较。

NOTE: `priority` 和 `stageId` 是 spark-scheduler-Schedulable.md#contract[Schedulable 契约] 的一部分。

CAUTION: FIXME _一图胜千言。_ 怎样用图来表示这个算法？

==== [[FairSchedulingAlgorithm]] FairSchedulingAlgorithm

`FairSchedulingAlgorithm` 是一种调度算法，按 `minShare`、`runningTasks` 和 `weight` 比较 `Schedulables`。

NOTE: `minShare`、`runningTasks` 和 `weight` 是 spark-scheduler-Schedulable.md#contract[Schedulable 契约] 的一部分。

.FairSchedulingAlgorithm
image::spark-pool-FairSchedulingAlgorithm.png[align="center"]

对每个输入的 `Schedulable`，`minShareRatio` 等于 `runningTasks` 除以 `minShare`（`minShare` 至少取 `1`），`taskToWeightRatio` 等于 `runningTasks` 除以 `weight`。

=== [[getSchedulableByName]] 按名称查找 Schedulable：`getSchedulableByName` 方法

[source, scala]
----
getSchedulableByName(schedulableName: String): Schedulable
----

NOTE: `getSchedulableByName` 是 <<spark-scheduler-Schedulable.md#getSchedulableByName, Schedulable 契约>> 的一部分，用于按名称查找 <<spark-scheduler-Schedulable.md#, Schedulable>>。

`getSchedulableByName`……FIXME

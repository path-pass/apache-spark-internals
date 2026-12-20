== FIFOSchedulableBuilder：FIFO 调度模式的 SchedulableBuilder

`FIFOSchedulableBuilder` 是一个 <<SchedulableBuilder, SchedulableBuilder>>，只持有一个 spark-scheduler-Pool.md[Pool]，该 Pool 在 <<creating-instance, 创建 `FIFOSchedulableBuilder`>> 时传入。

NOTE: `FIFOSchedulableBuilder` 是 scheduler:TaskSchedulerImpl.md#creating-instance[`TaskSchedulerImpl` 默认的 `SchedulableBuilder`]。

NOTE: 创建 `FIFOSchedulableBuilder` 时，`TaskSchedulerImpl` 会传入自己的 `rootPool`，它是 scheduler:TaskScheduler.md#contract[TaskScheduler 契约] 的一部分。

`FIFOSchedulableBuilder` 按以下方式实现 <<contract, SchedulableBuilder 契约>>：

* <<buildPools, buildPools>> 什么也不做。
* `addTaskSetManager` spark-scheduler-Pool.md#addSchedulable[通过 `addSchedulable` 把传入的 `Schedulable` 添加到唯一的根池 rootPool 中]，完全不考虑该 Schedulable 的属性。

=== [[creating-instance]] 创建 FIFOSchedulableBuilder 实例

创建 `FIFOSchedulableBuilder` 需要以下参数：

* [[rootPool]] `rootPool` spark-scheduler-Pool.md[Pool]

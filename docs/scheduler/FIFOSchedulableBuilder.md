# FIFOSchedulableBuilder：FIFO 调度模式的 SchedulableBuilder

`FIFOSchedulableBuilder` 是一个 SchedulableBuilder，只持有一个 [Pool](Pool.md)，该 Pool 在[创建 `FIFOSchedulableBuilder`](#creating-instance) 时传入。

!!! note

    `FIFOSchedulableBuilder` 是 [`TaskSchedulerImpl` 默认的 `SchedulableBuilder`](TaskSchedulerImpl.md#creating-instance)。

!!! note

    创建 `FIFOSchedulableBuilder` 时，`TaskSchedulerImpl` 会传入自己的 `rootPool`，它是 [TaskScheduler 契约](TaskScheduler.md#contract)的一部分。

`FIFOSchedulableBuilder` 按以下方式实现 SchedulableBuilder 契约：

* buildPools 什么也不做。
* `addTaskSetManager` [通过 `addSchedulable` 把传入的 `Schedulable` 添加到唯一的根池 rootPool 中](Pool.md#addSchedulable)，完全不考虑该 Schedulable 的属性。

## 创建 FIFOSchedulableBuilder 实例 { #creating-instance }

创建 `FIFOSchedulableBuilder` 需要以下参数：

* <span id="rootPool"></span> `rootPool` [Pool](Pool.md)

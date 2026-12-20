# 调度模式：Spark 属性 `spark.scheduler.mode` { #SchedulingMode }

*调度模式*，又称 _任务排序策略_、_调度策略_ 或 _调度顺序_，定义了确定任务执行顺序的策略。

调度模式属性 `schedulingMode` 是 [TaskScheduler 契约](TaskScheduler.md#schedulingMode)的一部分。

Spark 中 `TaskScheduler` 契约的唯一实现 [TaskSchedulerImpl](TaskSchedulerImpl.md) 通过配置属性 [spark.scheduler.mode](../configuration-properties.md) 设置 `schedulingMode`，默认值为 `FIFO`。`schedulingMode` _仅_ 用于设置 [rootPool](TaskScheduler.md#rootPool) 属性。[初始化 `TaskSchedulerImpl`](TaskSchedulerImpl.md#initialize) 时会进行这项设置。

可用的调度模式有三种：

* <span id="FIFO"></span> `FIFO`：不使用多个池，只有一个顶层的匿名池，其中的元素都是 [TaskSetManager](TaskSetManager.md) 对象；priority 值较小的 [Schedulable](Schedulable.md) 先被调度，相同时阶段较早者优先。
* <span id="FAIR"></span> `FAIR`：使用以 [rootPool](TaskScheduler.md#rootPool) 为顶层的[由 `Schedulable` 池及其子池构成的层次结构](FairSchedulableBuilder.md#buildPools)。
* <span id="NONE"></span> *NONE*（未使用）

!!! note

    在三种可能的 `SchedulingMode` 策略中，[TaskSchedulerImpl](TaskSchedulerImpl.md) 只支持 `FIFO` 和 `FAIR` 两种模式。

!!! note

    根池初始化完成后，调度模式就不再起作用了，因为表示根池的 [Schedulable](Schedulable.md) 已完全设置好。

    之后，[`TaskSchedulerImpl` 以 `TaskSets` 的形式提交任务以供执行](TaskSchedulerImpl.md#submitTasks)时会使用根池。

!!! note

    [根池](TaskScheduler.md#rootPool)是一个 `Schedulable`。参见 [Schedulable](Schedulable.md)。

## 使用 Spark UI 监控 FAIR 调度模式 { #fair-scheduling-sparkui }

!!! caution

    FIXME 待补充……

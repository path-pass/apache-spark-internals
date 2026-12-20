== [[SchedulingMode]] 调度模式：Spark 属性 `spark.scheduler.mode`

*调度模式*，又称 _任务排序策略_、_调度策略_ 或 _调度顺序_，定义了确定任务执行顺序的策略。

调度模式属性 `schedulingMode` 是 scheduler:TaskScheduler.md#schedulingMode[TaskScheduler 契约] 的一部分。

Spark 中 `TaskScheduler` 契约的唯一实现 scheduler:TaskSchedulerImpl.md[TaskSchedulerImpl] 通过配置属性 configuration-properties.md#spark.scheduler.mode[spark.scheduler.mode] 设置 `schedulingMode`，默认值为 `FIFO`。`schedulingMode` _仅_ 用于设置 scheduler:TaskScheduler.md#rootPool[rootPool] 属性。scheduler:TaskSchedulerImpl.md#initialize[初始化 `TaskSchedulerImpl`] 时会进行这项设置。

可用的调度模式有三种：

* [[FIFO]] `FIFO`：不使用多个池，只有一个顶层的匿名池，其中的元素都是 scheduler:TaskSetManager.md[TaskSetManager] 对象；priority 值较小的 scheduler:spark-scheduler-Schedulable.md[Schedulable] 先被调度，相同时阶段较早者优先。
* [[FAIR]] `FAIR`：使用以 scheduler:TaskScheduler.md#rootPool[rootPool] 为顶层的 scheduler:spark-scheduler-FairSchedulableBuilder.md#buildPools[由 `Schedulable` 池及其子池构成的层次结构]。
* [[NONE]] *NONE*（未使用）

NOTE: 在三种可能的 `SchedulingMode` 策略中，scheduler:TaskSchedulerImpl.md[TaskSchedulerImpl] 只支持 `FIFO` 和 `FAIR` 两种模式。

[NOTE]
====
根池初始化完成后，调度模式就不再起作用了，因为表示根池的 spark-scheduler-Schedulable.md[Schedulable] 已完全设置好。

之后，scheduler:TaskSchedulerImpl.md#submitTasks[`TaskSchedulerImpl` 以 `TaskSets` 的形式提交任务以供执行] 时会使用根池。 { #the-root-pool-is-later-used-when-schedulertaskschedulerimplmdsubmittaskstaskschedulerimpl-submits-tasks-as-tasksets-for-execution }
====

NOTE: scheduler:TaskScheduler.md#rootPool[根池] 是一个 `Schedulable`。参见 spark-scheduler-Schedulable.md[Schedulable]。

=== [[fair-scheduling-sparkui]] 使用 Spark UI 监控 FAIR 调度模式

CAUTION: FIXME 待补充……

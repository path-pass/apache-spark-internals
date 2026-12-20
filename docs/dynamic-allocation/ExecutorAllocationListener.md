# ExecutorAllocationListener

`ExecutorAllocationListener` 是一个 [SparkListener](../SparkListener.md)，它拦截关于阶段、任务和 executor 的事件，即 onStageSubmitted、onStageCompleted、onTaskStart、onTaskEnd、onExecutorAdded 和 onExecutorRemoved。[ExecutorAllocationManager](ExecutorAllocationManager.md) 可以借助这些事件动态管理 executor 池。

!!! note "内部类"
    `ExecutorAllocationListener` 是 [ExecutorAllocationManager](ExecutorAllocationManager.md) 的内部类，可以完全访问其内部注册表。

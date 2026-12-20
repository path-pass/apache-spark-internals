# JobListener { #joblistener }

`JobListener` 是[监听器](#implementations)的[抽象](#contract)。作业提交给 [DAGScheduler](DAGScheduler.md) 后，这些监听器监听作业的[完成](#taskSucceeded)或[失败](#jobFailed)事件。

## 契约 { #contract }

### <span id="taskSucceeded"> taskSucceeded { #tasksucceeded }

```scala
taskSucceeded(
  index: Int,
  result: Any): Unit
```

调用 `DAGScheduler` 的 [handleTaskCompletion](DAGScheduler.md#handleTaskCompletion) 或 [markMapStageJobAsFinished](DAGScheduler.md#markMapStageJobAsFinished) 时使用。

### <span id="jobFailed"> jobFailed { #jobfailed }

```scala
jobFailed(
  exception: Exception): Unit
```

调用 `DAGScheduler` 的 [cleanUpAfterSchedulerStop](DAGScheduler.md#cleanUpAfterSchedulerStop)、[handleJobSubmitted](DAGScheduler.md#handleJobSubmitted)、[handleMapStageSubmitted](DAGScheduler.md#handleMapStageSubmitted)、[handleTaskCompletion](DAGScheduler.md#handleTaskCompletion) 或 [failJobAndIndependentStages](DAGScheduler.md#failJobAndIndependentStages) 时使用。

## 实现 { #implementations }

* ApproximateActionListener
* [JobWaiter](JobWaiter.md)

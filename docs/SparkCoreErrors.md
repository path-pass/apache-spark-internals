# SparkCoreErrors { #sparkcoreerrors }

## numPartitionsGreaterThanMaxNumConcurrentTasksError { #numPartitionsGreaterThanMaxNumConcurrentTasksError }

```scala
numPartitionsGreaterThanMaxNumConcurrentTasksError(
  numPartitions: Int,
  maxNumConcurrentTasks: Int): Throwable
```

`numPartitionsGreaterThanMaxNumConcurrentTasksError` 使用给定的输入参数创建一个 [BarrierJobSlotsNumberCheckFailed](barrier-execution-mode/BarrierJobSlotsNumberCheckFailed.md)。

---

以下情况会使用 `numPartitionsGreaterThanMaxNumConcurrentTasksError`：

* 调用 `DAGScheduler` 的 [checkBarrierStageWithNumSlots](scheduler/DAGScheduler.md#checkBarrierStageWithNumSlots) 时

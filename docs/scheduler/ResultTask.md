# ResultTask { #resulttask }

`ResultTask[T, U]` 是一种 [Task](Task.md)，它在包含 `T` 类型记录的[分区](#partition)上[执行](#runTask)分区处理函数，生成 `U` 类型的结果并发回 driver。

```text
T -- [ResultTask] --> U
```

## 创建实例 { #creating-instance }

创建 `ResultTask` 需要以下参数：

* <span id="stageId"> [Stage](Stage.md) ID
* <span id="stageAttemptId"> 阶段尝试 ID
* <span id="taskBinary"> 包含序列化后的任务的[广播变量](../broadcast-variables/index.md)（`Broadcast[Array[Byte]]`）
* <span id="partition"> 要计算的 [Partition](../rdd/Partition.md)
* <span id="locs"> [TaskLocation](../scheduler/TaskLocation.md)
* <span id="outputId"> 输出 ID
* <span id="localProperties"> [本地属性](../SparkContext.md#localProperties)
* <span id="serializedTaskMetrics"> 序列化后的 [TaskMetrics](../executor/TaskMetrics.md)（`Array[Byte]`）
* <span id="jobId"> [ActiveJob](ActiveJob.md) ID（可选）
* <span id="appId"> 应用程序 ID（可选）
* <span id="appAttemptId"> 应用程序尝试 ID（可选）
* <span id="isBarrier"> `isBarrier` 标志（默认值：`false`）

以下情况会创建 `ResultTask`：

* 请求 `DAGScheduler` 为 [ResultStage](ResultStage.md) [提交缺失的任务](DAGScheduler.md#submitMissingTasks)时

## <span id="runTask"> 运行任务 { #running-task }

```scala
runTask(
  context: TaskContext): U
```

`runTask` 是 [Task](Task.md#runTask) 抽象的一部分。

`runTask` 使用[闭包序列化器](../SparkEnv.md#closureSerializer)，从[广播变量](#taskBinary)中反序列化出 [RDD](../rdd/RDD.md) 和分区处理函数。

最后，`runTask` 对 `RDD` 的[分区](#partition)中的记录执行该函数。

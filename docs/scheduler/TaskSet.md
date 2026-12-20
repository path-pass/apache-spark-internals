# TaskSet { #taskset }

`TaskSet` 是某个[阶段](#stageId)的某次[执行尝试](#stageAttemptId)中所有 **缺失**（即 *尚未计算*）的独立任务组成的[集合](#tasks)。所谓缺失，是指这些任务的计算结果不可用，即没有以 RDD 数据块的形式存在于 executor 上的 [BlockManager](../storage/BlockManager.md) 中。

换句话说，`TaskSet` 代表阶段中缺失的分区。这些分区对应的任务可以利用集群上已有的数据（例如先前阶段的 map 输出文件）立即运行；不过，如果这些数据变得不可用，任务就可能失败。

由于这些[任务](#tasks)只是缺失的任务，其数量不一定等于[阶段](#stageId)的全部任务数。对于全新的、从未尝试计算过的阶段，两者正好相等。

一旦 `DAGScheduler` 把缺失的任务[提交](DAGScheduler.md#submitMissingTasks)给 [TaskScheduler](TaskScheduler.md) 执行，`TaskSet` 的执行就由 [TaskSetManager](TaskSetManager.md) 管理，它根据 [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures) 限制单个任务的失败次数。

## 创建实例 { #creating-instance }

创建 `TaskSet` 需要以下参数：

* <span id="tasks"> [Task](Task.md)
* <span id="stageId"> 阶段 ID
* <span id="stageAttemptId"> 阶段执行尝试 ID
* [FIFO 优先级](#priority)
* <span id="properties"> [本地属性](../SparkContext.md#localProperties)
* <span id="resourceProfileId"> 资源配置 ID

以下情况会创建 `TaskSet`：

* 请求 `DAGScheduler` [提交阶段中缺失的任务](DAGScheduler.md#submitMissingTasks)时

## <span id="id"> ID { #id }

```scala
id: String
```

`TaskSet` 由 `id` 唯一标识，其格式为 [stageId](#stageId) 后接 [stageAttemptId](#stageAttemptId)，中间用句点（`.`）分隔：

```text
[stageId].[stageAttemptId]
```

## <span id="toString"> 文本表示 { #textual-representation }

```scala
toString: String
```

`toString` 遵循以下格式：

```text
TaskSet [stageId].[stageAttemptId]
```

## <span id="priority"><span id="fifo-scheduling"> 任务调度优先级（FIFO 调度） { #task-scheduling-prioritization-fifo-scheduling }

[创建](#creating-instance) `TaskSet` 时会传入一个 `priority`。

优先级是在所有需要该阶段的活跃作业中，创建时间最早的那个作业的 ID，在请求 `DAGScheduler` [提交阶段中缺失的任务](DAGScheduler.md#submitMissingTasks)时传入。

提交执行后，该优先级就成为 `TaskSetManager`（一种 [Schedulable](Schedulable.md)）的[优先级](TaskSetManager.md#priority)，在 [FIFO](Pool.md#FIFOSchedulingAlgorithm) 调度模式下用于 **任务优先级排序**，即 *确定任务调度的先后*。

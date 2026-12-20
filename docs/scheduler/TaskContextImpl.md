# TaskContextImpl { #taskcontextimpl }

`TaskContextImpl` 是 [TaskContext](TaskContext.md) 的一种具体实现。

## 创建实例 { #creating-instance }

创建 `TaskContextImpl` 需要以下参数：

* <span id="stageId"> [Stage](Stage.md) ID
* <span id="stageAttemptNumber"> `Stage` 执行尝试 ID
* <span id="partitionId"> 分区 ID
* <span id="taskAttemptId"> 任务执行尝试 ID
* <span id="attemptNumber"> 尝试编号
* <span id="taskMemoryManager"> [TaskMemoryManager](../memory/TaskMemoryManager.md)
* <span id="localProperties"> [本地属性](../SparkContext.md#localProperties)
* <span id="metricsSystem"> [MetricsSystem](../metrics/MetricsSystem.md)
* <span id="taskMetrics"> [TaskMetrics](../executor/TaskMetrics.md)
* [资源](#resources)

以下情况会创建 `TaskContextImpl`：

* 调用 `Task` 的 [run](Task.md#run) 时

### 资源 { #resources }

??? note "TaskContext"

    ```scala
    resources: Map[String, ResourceInformation]
    ```

    `resources` 是 [TaskContext](TaskContext.md#resources) 抽象的一部分。

[创建](#creating-instance) `TaskContextImpl` 时可以传入资源（名称）。

这些资源在调用 `Task` 的 [run](Task.md#run) 时传入，而它们又来自 [TaskRunner](../executor/TaskRunner.md#taskDescription) 的 [TaskDescription](TaskDescription.md#resources)。

## <span id="BarrierTaskContext"> BarrierTaskContext { #barriertaskcontext }

对于[屏障任务](Task.md#isBarrier)，`TaskContextImpl` 以 [BarrierTaskContext](../barrier-execution-mode/BarrierTaskContext.md) 的形式提供。

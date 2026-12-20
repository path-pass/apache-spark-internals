# SparkListenerTaskEnd { #sparklistenertaskend }

`SparkListenerTaskEnd` 是一种 [SparkListenerEvent](SparkListenerEvent.md)。

以下情况会发布（并[创建](#creating-instance)）`SparkListenerTaskEnd`：

* 调用 `DAGScheduler` 的 [postTaskEnd](scheduler/DAGScheduler.md#postTaskEnd) 时

通过 [SparkListenerInterface.onTaskEnd](SparkListenerInterface.md#onTaskEnd) 拦截 `SparkListenerTaskEnd`

## 创建实例 { #creating-instance }

创建 `SparkListenerTaskEnd` 需要以下参数：

* <span id="stageId"> 阶段 ID
* <span id="stageAttemptId"> 阶段尝试 ID
* <span id="taskType"> 任务类型
* <span id="reason"> `TaskEndReason`
* <span id="taskInfo"> [TaskInfo](scheduler/TaskInfo.md)
* <span id="taskExecutorMetrics"> `ExecutorMetrics`
* <span id="taskMetrics"> [TaskMetrics](executor/TaskMetrics.md)

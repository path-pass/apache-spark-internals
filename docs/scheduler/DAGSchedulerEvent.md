# DAGSchedulerEvent { #dagschedulerevent }

`DAGSchedulerEvent` 是 [DAGScheduler](DAGScheduler.md) 所处理事件的抽象。DAGScheduler 在 [dag-scheduler-event-loop 守护线程](DAGSchedulerEventProcessLoop.md)上处理这些事件。

## <span id="AllJobsCancelled"> AllJobsCancelled { #alljobscancelled }

不携带额外信息

调用 `DAGScheduler` 的 [cancelAllJobs](DAGScheduler.md#cancelAllJobs) 时发布

事件处理器：[doCancelAllJobs](DAGScheduler.md#doCancelAllJobs)

## <span id="BeginEvent"> BeginEvent { #beginevent }

携带以下信息：

* [Task](Task.md)
* [TaskInfo](TaskInfo.md)

调用 `DAGScheduler` 的 [taskStarted](DAGScheduler.md#taskStarted) 时发布

事件处理器：[handleBeginEvent](DAGScheduler.md#handleBeginEvent)

## <span id="CompletionEvent"> CompletionEvent { #completionevent }

携带以下信息：

* <span id="CompletionEvent-task"> 已完成的 [Task](Task.md)
* <span id="CompletionEvent-reason"> `TaskEndReason`
* <span id="CompletionEvent-result"> 结果（计算出的值）
* <span id="CompletionEvent-accumUpdates"> [AccumulatorV2](../accumulators/AccumulatorV2.md) 更新
* <span id="CompletionEvent-metricPeaks"> 指标峰值
* <span id="CompletionEvent-taskInfo"> [TaskInfo](TaskInfo.md)

调用 `DAGScheduler` 的 [taskEnded](DAGScheduler.md#taskEnded) 时发布

事件处理器：[handleTaskCompletion](DAGScheduler.md#handleTaskCompletion)

## <span id="ExecutorAdded"> ExecutorAdded { #executoradded }

携带以下信息：

* Executor ID
* 主机名

调用 `DAGScheduler` 的 [executorAdded](DAGScheduler.md#executorAdded) 时发布

事件处理器：[handleExecutorAdded](DAGScheduler.md#handleExecutorAdded)

## <span id="ExecutorLost"> ExecutorLost { #executorlost }

携带以下信息：

* Executor ID
* 原因

调用 `DAGScheduler` 的 [executorLost](DAGScheduler.md#executorLost) 时发布

事件处理器：[handleExecutorLost](DAGScheduler.md#handleExecutorLost)

## <span id="GettingResultEvent"> GettingResultEvent { #gettingresultevent }

携带以下信息：

* [TaskInfo](TaskInfo.md)

调用 `DAGScheduler` 的 [taskGettingResult](DAGScheduler.md#taskGettingResult) 时发布

事件处理器：[handleGetTaskResult](DAGScheduler.md#handleGetTaskResult)

## <span id="JobCancelled"> JobCancelled { #jobcancelled }

JobCancelled 事件携带以下信息：

* 作业 ID
* 原因（可选）

调用 `DAGScheduler` 的 [cancelJob](DAGScheduler.md#cancelJob) 时发布

事件处理器：[handleJobCancellation](DAGScheduler.md#handleJobCancellation)

## <span id="JobGroupCancelled"> JobGroupCancelled { #jobgroupcancelled }

携带以下信息：

* 组 ID

调用 `DAGScheduler` 的 [cancelJobGroup](DAGScheduler.md#cancelJobGroup) 时发布

事件处理器：[handleJobGroupCancelled](DAGScheduler.md#handleJobGroupCancelled)

## <span id="JobSubmitted"> JobSubmitted { #jobsubmitted }

携带以下信息：

* [作业 ID](DAGScheduler.md#nextJobId)
* [RDD](../rdd/RDD.md)
* 分区处理函数，接收一个 [TaskContext](TaskContext.md) 和分区数据，函数类型为 `(TaskContext, Iterator[_]) => _`
* 待计算分区的 ID
* `CallSite`
* [JobListener](JobListener.md)，用于持续接收阶段执行状态的更新
* [执行属性](../SparkContext.md#localProperties)

以下情况会发布：

* 请求 `DAGScheduler` [提交作业](DAGScheduler.md#submitJob)、[运行近似作业](DAGScheduler.md#runApproximateJob)或调用其 [handleJobSubmitted](DAGScheduler.md#handleJobSubmitted) 时

事件处理器：[handleJobSubmitted](DAGScheduler.md#handleJobSubmitted)

## <span id="MapStageSubmitted"> MapStageSubmitted { #mapstagesubmitted }

携带以下信息：

* 作业 ID
* [ShuffleDependency](../rdd/ShuffleDependency.md)
* CallSite
* [JobListener](JobListener.md)
* 执行属性

以下情况会发布：

* 请求 `DAGScheduler` [提交 MapStage 以供执行](DAGScheduler.md#submitMapStage)时

事件处理器：[handleMapStageSubmitted](DAGScheduler.md#handleMapStageSubmitted)

## <span id="ResubmitFailedStages"> ResubmitFailedStages { #resubmitfailedstages }

不携带额外信息。

调用 `DAGScheduler` 的 [handleTaskCompletion](DAGScheduler.md#handleTaskCompletion) 时发布

事件处理器：[resubmitFailedStages](DAGScheduler.md#resubmitFailedStages)

## <span id="ShuffleMergeFinalized"> ShuffleMergeFinalized { #shufflemergefinalized }

携带以下信息：

* [ShuffleMapStage](ShuffleMapStage.md)

以下情况会发布：

* 调用 `DAGScheduler` 的 [finalizeShuffleMerge](DAGScheduler.md#finalizeShuffleMerge) 时

事件处理器：[handleShuffleMergeFinalized](DAGScheduler.md#handleShuffleMergeFinalized)

## <span id="SpeculativeTaskSubmitted"> SpeculativeTaskSubmitted { #speculativetasksubmitted }

携带以下信息：

* [Task](Task.md)

调用 `DAGScheduler` 的 [speculativeTaskSubmitted](DAGScheduler.md#speculativeTaskSubmitted) 时发布

事件处理器：[handleSpeculativeTaskSubmitted](DAGScheduler.md#handleSpeculativeTaskSubmitted)

## <span id="StageCancelled"> StageCancelled { #stagecancelled }

携带以下信息：

* 阶段 ID
* 原因（可选）

调用 `DAGScheduler` 的 [cancelStage](DAGScheduler.md#cancelStage) 时发布

事件处理器：[handleStageCancellation](DAGScheduler.md#handleStageCancellation)

## <span id="TaskSetFailed"> TaskSetFailed { #tasksetfailed }

携带以下信息：

* [TaskSet](TaskSet.md)
* 原因
* 异常（可选）

调用 `DAGScheduler` 的 [taskSetFailed](DAGScheduler.md#taskSetFailed) 时发布

事件处理器：[handleTaskSetFailed](DAGScheduler.md#handleTaskSetFailed)

## <span id="WorkerRemoved"> WorkerRemoved { #workerremoved }

携带以下信息：

* Worker ID
* 主机名
* 原因

调用 `DAGScheduler` 的 [workerRemoved](DAGScheduler.md#workerRemoved) 时发布

事件处理器：[handleWorkerRemoved](DAGScheduler.md#handleWorkerRemoved)

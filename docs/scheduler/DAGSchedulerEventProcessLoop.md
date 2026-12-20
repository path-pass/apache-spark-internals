# DAGSchedulerEventProcessLoop { #dagschedulereventprocessloop }

`DAGSchedulerEventProcessLoop` 是一个负责处理 [DAGSchedulerEvent](DAGSchedulerEvent.md) 的守护线程，独立于其所属 [DAGScheduler](#dagScheduler) 的线程运行。

`DAGSchedulerEventProcessLoop` 以 **dag-scheduler-event-loop** 为名注册。

`DAGSchedulerEventProcessLoop` 使用可以无限增长的阻塞双端队列 [java.util.concurrent.LinkedBlockingDeque]({{ java.api }}/java/util/concurrent/LinkedBlockingDeque.html)。

## 创建实例 { #creating-instance }

创建 `DAGSchedulerEventProcessLoop` 需要以下参数：

* <span id="dagScheduler"> [DAGScheduler](DAGScheduler.md)

以下情况会创建 `DAGSchedulerEventProcessLoop`：

* [创建](DAGScheduler.md#eventProcessLoop) `DAGScheduler` 时

## <span id="onReceive"><span id="doOnReceive"> 处理事件 { #processing-event }

DAGSchedulerEvent | 事件处理器
------------------|--------------
 [AllJobsCancelled](DAGSchedulerEvent.md#AllJobsCancelled) | [doCancelAllJobs](DAGScheduler.md#doCancelAllJobs)
 [BeginEvent](DAGSchedulerEvent.md#BeginEvent) | [handleBeginEvent](DAGScheduler.md#handleBeginEvent)
 [CompletionEvent](DAGSchedulerEvent.md#CompletionEvent) | [handleTaskCompletion](DAGScheduler.md#handleTaskCompletion)
 [ExecutorAdded](DAGSchedulerEvent.md#ExecutorAdded) | [handleExecutorAdded](DAGScheduler.md#handleExecutorAdded)
 [ExecutorLost](DAGSchedulerEvent.md#ExecutorLost) | [handleExecutorLost](DAGScheduler.md#handleExecutorLost)
 [GettingResultEvent](DAGSchedulerEvent.md#GettingResultEvent) | [handleGetTaskResult](DAGScheduler.md#handleGetTaskResult)
 [JobCancelled](DAGSchedulerEvent.md#JobCancelled) | [handleJobCancellation](DAGScheduler.md#handleJobCancellation)
 [JobGroupCancelled](DAGSchedulerEvent.md#JobGroupCancelled) | [handleJobGroupCancelled](DAGScheduler.md#handleJobGroupCancelled)
 [JobSubmitted](DAGSchedulerEvent.md#JobSubmitted) | [handleJobSubmitted](DAGScheduler.md#handleJobSubmitted)
 [MapStageSubmitted](DAGSchedulerEvent.md#MapStageSubmitted) | [handleMapStageSubmitted](DAGScheduler.md#handleMapStageSubmitted)
 [ResubmitFailedStages](DAGSchedulerEvent.md#ResubmitFailedStages) | [resubmitFailedStages](DAGScheduler.md#resubmitFailedStages)
 [SpeculativeTaskSubmitted](DAGSchedulerEvent.md#SpeculativeTaskSubmitted) | [handleSpeculativeTaskSubmitted](DAGScheduler.md#handleSpeculativeTaskSubmitted)
 [StageCancelled](DAGSchedulerEvent.md#StageCancelled) | [handleStageCancellation](DAGScheduler.md#handleStageCancellation)
 [TaskSetFailed](DAGSchedulerEvent.md#TaskSetFailed) | [handleTaskSetFailed](DAGScheduler.md#handleTaskSetFailed)
 [WorkerRemoved](DAGSchedulerEvent.md#WorkerRemoved) | [handleWorkerRemoved](DAGScheduler.md#handleWorkerRemoved)

### <span id="ShuffleMergeFinalized"> ShuffleMergeFinalized { #shufflemergefinalized }

* 事件：[ShuffleMergeFinalized](DAGSchedulerEvent.md#ShuffleMergeFinalized)
* 事件处理器：[handleShuffleMergeFinalized](DAGScheduler.md#handleShuffleMergeFinalized)

## <span id="timer"> messageProcessingTime 计时器 { #messageprocessingtime-timer }

`DAGSchedulerEventProcessLoop` 使用计时器 [messageProcessingTime](DAGSchedulerSource.md#messageProcessingTimer) 测量[处理事件](#onReceive)所用的时间。

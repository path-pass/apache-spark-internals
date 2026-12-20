# FetchFailedException { #fetchfailedexception }

任务运行期间，如果 `ShuffleBlockFetcherIterator` 无法[拉取 shuffle 数据块](../storage/ShuffleBlockFetcherIterator.md#throwFetchFailedException)，就[可能抛出](../executor/TaskRunner.md#run-FetchFailedException) `FetchFailedException` 异常。

报告 `FetchFailedException` 时，`TaskRunner` 会[捕获它并通知 ExecutorBackend](../executor/TaskRunner.md#run-FetchFailedException)（任务状态为 `TaskState.FAILED`）。

## 创建实例 { #creating-instance }

创建 `FetchFailedException` 需要以下参数：

* <span id="bmAddress"> [BlockManagerId](../storage/BlockManagerId.md)
* <span id="shuffleId"> Shuffle ID
* <span id="mapId"> Map ID
* <span id="mapIndex"> Map 索引
* <span id="reduceId"> Reduce ID
* <span id="message"> 错误消息
* [错误原因](#cause)

创建时，`FetchFailedException` 会调用当前 [TaskContext](../scheduler/TaskContext.md#get) 的 [setFetchFailed](../scheduler/TaskContext.md#setFetchFailed)。

以下情况会创建 `FetchFailedException`：

* 请求 `ShuffleBlockFetcherIterator` 针对 `ShuffleBlockId` 或 `ShuffleBlockBatchId` [抛出 FetchFailedException](../storage/ShuffleBlockFetcherIterator.md#throwFetchFailedException) 时

## <span id="cause"> 错误原因 { #error-cause }

[创建](#creating-instance) `FetchFailedException` 时可以传入一个错误原因。

`FetchFailedException` 的根本原因通常是：管理所请求 shuffle 数据块的 [BlockManager](../storage/BlockManager.md) 所在的 [Executor](../executor/Executor.md) 已丢失、不再可用，原因有以下几种：

1. 可能抛出了 `OutOfMemoryError`（即 _OOM_）或其他未处理的异常
1. Spark 应用程序的 executor 运行在 worker 上。管理这些 worker 的集群管理器（例如 Kubernetes、Hadoop YARN）会强制执行容器内存限制，并最终因该 executor 占用内存过多而决定杀死它

解决办法通常是调整 Spark 应用程序的内存配置。

## <span id="TaskContext"> TaskContext { #taskcontext }

[TaskContext](../scheduler/TaskContext.md) 提供 [setFetchFailed](../scheduler/TaskContext.md#setFetchFailed) 和 [fetchFailed](../scheduler/TaskContext.md#fetchFailed)，用来原样保存 `FetchFailedException`（不论用户代码中发生了什么）。

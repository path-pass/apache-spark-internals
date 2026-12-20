# Executor { #executor }

Spark 应用程序会启动一个或多个 [Executor](Executor.md) 来[执行任务](Executor.md#launchTask)。

默认情况下（即 **Executor 静态分配**），executor 会在 Spark 应用程序的整个生命周期内运行（这与[动态分配](../dynamic-allocation/index.md)不同）。

executor 由 [ExecutorBackend](ExecutorBackend.md) 管理。

executor 会向 driver 上的 [HeartbeatReceiver RPC 端点](Executor.md#heartbeatReceiverRef)[报告心跳以及活动任务的部分指标](Executor.md#startDriverHeartbeater)。

![HeartbeatReceiver 的 Heartbeat 消息处理器](../images/executor/HeartbeatReceiver-Heartbeat.png)

executor（通过 [BlockManager](../storage/BlockManager.md)）为 Spark 应用程序中缓存的 `RDD` 提供内存存储。

executor 启动后，首先会向 driver 注册自己，从而与 driver 直接建立通信通道，用于接收要执行的任务。

![在 executor 上使用 TaskRunner 启动任务](../images/executor/executor-taskrunner-executorbackend.png)

executor 的[资源 offer](Executor.md#resource-offers)由 executor ID 和其所在的主机描述。

executor 在其生命周期内可以并行或串行地运行多个任务，并跟踪[正在运行的任务](Executor.md#runningTasks)。

executor 使用名为 [Executor task launch worker](Executor.md#threadPool) 的线程池[启动任务](Executor.md#launchTask)。

executor 使用[心跳发送线程](Executor.md#heartbeater)发送[指标](Executor.md#metrics)（以及心跳）。

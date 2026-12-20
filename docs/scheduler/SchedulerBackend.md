# SchedulerBackend { #schedulerbackend }

`SchedulerBackend` 是[任务调度后端](#implementations)的[抽象](#contract)，可以[重新发起](#reviveOffers)来自集群管理器的资源 offer。

借助 `SchedulerBackend` 抽象，`TaskSchedulerImpl` 可以使用各种集群管理器，每种集群管理器都有自己的资源 offer 和任务调度模式。

!!! note
    调度后端系统假定采用类似 [Apache Mesos](http://mesos.apache.org/) 的调度模型：当有机器可用时，“应用程序”会收到 **资源 offer**，从而可以在这些机器上启动任务。获得所需的资源后，调度后端就可以启动 executor。

## 契约 { #contract }

### <span id="applicationAttemptId"> applicationAttemptId { #applicationattemptid }

```scala
applicationAttemptId(): Option[String]
```

当前 Spark 应用程序的 **执行尝试 ID**

默认值：`None`（未定义）

以下情况会使用：

* 从 `TaskSchedulerImpl` 获取 [Spark 应用程序的执行尝试 ID](TaskSchedulerImpl.md#applicationAttemptId)时

### <span id="applicationId"><span id="appId"> applicationId { #applicationid }

```scala
applicationId(): String
```

当前 Spark 应用程序的 **唯一标识符**

默认值：`spark-application-[currentTimeMillis]`

以下情况会使用：

* 从 `TaskSchedulerImpl` 获取 [Spark 应用程序的唯一标识符](TaskSchedulerImpl.md#applicationId)时

### <span id="defaultParallelism"> 默认并行度 { #default-parallelism }

```scala
defaultParallelism(): Int
```

**默认并行度**，即确定作业规模时对阶段中任务数的建议值

以下情况会使用：

* 从 `TaskSchedulerImpl` 获取[默认并行度](TaskSchedulerImpl.md#defaultParallelism)时

### <span id="getDriverAttributes"> getDriverAttributes { #getdriverattributes }

```scala
getDriverAttributes: Option[Map[String, String]]
```

默认值：`None`

以下情况会使用：

* 调用 `SparkContext` 的 [postApplicationStart](../SparkContext.md#postApplicationStart) 时

### <span id="getDriverLogUrls"> getDriverLogUrls { #getdriverlogurls }

```scala
getDriverLogUrls: Option[Map[String, String]]
```

**Driver 日志 URL**

默认值：`None`（未定义）

以下情况会使用：

* 调用 `SparkContext` 的 [postApplicationStart](../SparkContext.md#postApplicationStart) 时

### <span id="isReady"> isReady { #isready }

```scala
isReady(): Boolean
```

表示当前 `SchedulerBackend` 是否已就绪：已就绪返回 `true`，否则返回 `false`

默认值：`true`

以下情况会使用：

* 请求 `TaskSchedulerImpl` [等待调度后端就绪](TaskSchedulerImpl.md#waitBackendReady)时

### <span id="killTask"> 杀死任务 { #killing-task }

```scala
killTask(
  taskId: Long,
  executorId: String,
  interruptThread: Boolean,
  reason: String): Unit
```

杀死给定的任务

默认抛出 `UnsupportedOperationException`

以下情况会使用：

* 调用 `TaskSchedulerImpl` 的 [killTaskAttempt](TaskSchedulerImpl.md#killTaskAttempt) 和 [killAllTaskAttempts](TaskSchedulerImpl.md#killAllTaskAttempts) 时
* 请求 `TaskSetManager` [处理已成功完成的任务尝试](TaskSetManager.md#handleSuccessfulTask)时

### 最大并发任务数 { #maxNumConcurrentTasks }

```scala
maxNumConcurrentTasks(
  rp: ResourceProfile): Int
```

基于给定的 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md)，可以启动的 **最大并发任务数**

参见：

* [CoarseGrainedSchedulerBackend](CoarseGrainedSchedulerBackend.md#maxNumConcurrentTasks)
* [LocalSchedulerBackend](../local/LocalSchedulerBackend.md#maxNumConcurrentTasks)

以下情况会使用：

* 从 `SparkContext` 获取[最大并发任务数](../SparkContext.md#maxNumConcurrentTasks)时

### <span id="reviveOffers"> reviveOffers { #reviveoffers }

```scala
reviveOffers(): Unit
```

处理来自调度系统的资源分配 offer

请求 `TaskSchedulerImpl` 执行以下操作时会使用：

* [提交 TaskSet 中的任务](TaskSchedulerImpl.md#submitTasks)

* [处理任务状态更新](TaskSchedulerImpl.md#statusUpdate)

* [通知 TaskSetManager 有任务失败](TaskSchedulerImpl.md#handleFailedTask)

* [检查是否有可进行推测执行的任务](TaskSchedulerImpl.md#checkSpeculatableTasks)

* [处理 executor 丢失事件](TaskSchedulerImpl.md#executorLost)

### <span id="start"> 启动 SchedulerBackend { #starting-schedulerbackend }

```scala
start(): Unit
```

启动当前 `SchedulerBackend`

以下情况会使用：

* 调用 `TaskSchedulerImpl` 的 [start](TaskSchedulerImpl.md#start) 时

### <span id="stop"> stop { #stop }

```scala
stop(): Unit
```

停止当前 `SchedulerBackend`

以下情况会使用：

* 调用 `TaskSchedulerImpl` 的 [stop](TaskSchedulerImpl.md#stop) 时

## 实现 { #implementations }

* [CoarseGrainedSchedulerBackend](CoarseGrainedSchedulerBackend.md)
* [LocalSchedulerBackend](../local/LocalSchedulerBackend.md)
* MesosFineGrainedSchedulerBackend

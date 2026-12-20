# TaskResultGetter { #taskresultgetter }

`TaskResultGetter` 是 scheduler:TaskSchedulerImpl.md#statusUpdate[TaskSchedulerImpl] 的辅助类，用于 _异步_ 反序列化 <<enqueueSuccessfulTask, 成功任务的结果>>（可能需要拉取远程数据块）或 <<enqueueFailedTask, 任务失败的原因>>。

CAUTION: FIXME 补一张依赖关系图

TIP: 参见 Task 中的 scheduler:Task.md#states[任务状态]，了解不同的任务状态。

NOTE: scheduler:TaskSchedulerImpl.md#creating-instance[创建 `TaskSchedulerImpl`] 时，会同时创建唯一的 `TaskResultGetter` 实例。

创建 `TaskResultGetter` 需要一个 core:SparkEnv.md[SparkEnv] 和一个 scheduler:TaskSchedulerImpl.md[TaskSchedulerImpl]；scheduler:TaskSchedulerImpl.md#stop[`TaskSchedulerImpl` 停止] 时，它也随之停止。

`TaskResultGetter` 借助 <<task-result-getter, 异步任务执行器 `task-result-getter`>> 工作。

[TIP]
====
为 `org.apache.spark.scheduler.TaskResultGetter` logger 启用 `DEBUG` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```
log4j.logger.org.apache.spark.scheduler.TaskResultGetter=DEBUG
```

参见 spark-logging.md[日志]。 { #refer-to-spark-loggingmdlogging }
====

=== [[getTaskResultExecutor]][[task-result-getter]] 异步任务执行器 `task-result-getter`

[source, scala]
----
getTaskResultExecutor: ExecutorService
----

`getTaskResultExecutor` 创建一个守护线程池，线程数为 <<spark_resultGetter_threads, spark.resultGetter.threads>>，线程名前缀为 `task-result-getter`。

TIP: 参阅 `getTaskResultExecutor` 底层使用的 [java.util.concurrent.ThreadPoolExecutor](https://docs.oracle.com/javase/8/docs/api/java/util/concurrent/ThreadPoolExecutor.html)。

=== [[stop]] `stop` 方法

[source, scala]
----
stop(): Unit
----

`stop` 停止内部的 <<task-result-getter, 异步任务执行器 `task-result-getter`>>。

=== [[serializer]] `serializer` 属性

[source, scala]
----
serializer: ThreadLocal[SerializerInstance]
----

`serializer` 是线程本地的 serializer:SerializerInstance.md[SerializerInstance]，`TaskResultGetter` 用它反序列化包含 ``TaskResult`` 或 `TaskEndReason` 的字节缓冲区。

为新线程创建时，`serializer` 会用 core:SparkEnv.md#closureSerializer[SparkEnv.closureSerializer] 的新 `Serializer` 实例初始化。

NOTE: `TaskResultGetter` 使用 [java.lang.ThreadLocal](https://docs.oracle.com/javase/8/docs/api/java/lang/ThreadLocal.html) 来保存线程本地变量 `SerializerInstance`。

=== [[taskResultSerializer]] `taskResultSerializer` 属性

[source, scala]
----
taskResultSerializer: ThreadLocal[SerializerInstance]
----

`taskResultSerializer` 是线程本地的 serializer:SerializerInstance.md[SerializerInstance]，`TaskResultGetter` 用它来……

为新线程创建时，`taskResultSerializer` 会用 core:SparkEnv.md#serializer[SparkEnv.serializer] 的新 `Serializer` 实例初始化。

NOTE: `TaskResultGetter` 使用 [java.lang.ThreadLocal](https://docs.oracle.com/javase/8/docs/api/java/lang/ThreadLocal.html) 来保存线程本地变量 `SerializerInstance`。

## <span id="enqueueSuccessfulTask"> 把成功的任务加入队列 { #enqueuing-successful-task }

```scala
enqueueSuccessfulTask(
  taskSetManager: TaskSetManager,
  tid: Long,
  serializedData: ByteBuffer): Unit
```

`enqueueSuccessfulTask` 向异步任务执行器 <<getTaskResultExecutor, task-result-getter>> 提交一个异步任务。该任务先把 `serializedData` 反序列化为 `DirectTaskResult`，再用 `DirectTaskResult` 的大小更新内部累加器，最后通知 `TaskSchedulerImpl` 任务 `tid` 已完成，以及任务结果 scheduler:TaskSchedulerImpl.md#handleSuccessfulTask[已成功接收] 或 scheduler:TaskSchedulerImpl.md#handleFailedTask[未成功接收]。

NOTE: `enqueueSuccessfulTask` 只是一个加入队列的异步任务，会在将来某个时刻由异步任务执行器 <<getTaskResultExecutor, task-result-getter>> 执行。

入队的任务首先使用内部的线程本地变量 <<serializer, serializer>> 把 `serializedData` 反序列化为 `TaskResult`。

对于 [DirectTaskResult](TaskResult.md#DirectTaskResult)，该任务会 scheduler:TaskSetManager.md#canFetchMoreResults[检查可用于任务结果的内存]；如果任务结果的总大小超过 configuration-properties.md#spark.driver.maxResultSize[spark.driver.maxResultSize]，就直接返回。

!!! note
    `enqueueSuccessfulTask` 只是一个线程，从线程返回就意味着不再做其他事情。正因如此，内存不足时，[配额检查会中止任务集](TaskSetManager.md#canFetchMoreResults)。

否则，当 _确实_ 有足够的内存容纳任务结果时，它会使用内部的线程本地变量 <<taskResultSerializer, taskResultSerializer>> 反序列化该 `DirectTaskResult`。

对于 [IndirectTaskResult](TaskResult.md#IndirectTaskResult)，该任务会检查可用于任务结果的内存；如果任务结果的总大小可能超过上限，就 storage:BlockManagerMaster.md#removeBlock[移除该数据块] 并直接返回。

否则，当 _确实_ 有足够的内存容纳任务结果时，会记录如下 DEBUG 日志：

```text
Fetching indirect task result for TID [tid]
```

该任务 scheduler:TaskSchedulerImpl.md#handleTaskGettingResult[通知 `TaskSchedulerImpl` 即将拉取存放任务结果的远程数据块]，然后 storage:BlockManager.md#getRemoteBytes[以序列化字节的形式从远程 block manager 获取该数据块]。

如果无法拉取该数据块，该任务就会 scheduler:TaskSchedulerImpl.md#handleFailedTask[通知 `TaskSchedulerImpl`]，并将失败原因指定为 `TaskResultLost`，然后直接返回。

NOTE: `enqueueSuccessfulTask` 只是一个线程，从线程返回就意味着不再做其他事情，因此真正的处理发生在 scheduler:TaskSchedulerImpl.md#handleFailedTask[通知 `TaskSchedulerImpl`] 时。

接着，该任务使用内部的线程本地变量 <<serializer, serializer>>，将以序列化字节缓冲区形式保存的任务结果反序列化为 [DirectTaskResult](TaskResult.md#DirectTaskResult)。然后，与处理 `DirectTaskResult` 时一样，再使用内部的线程本地变量 <<taskResultSerializer, taskResultSerializer>> 进行第二次反序列化。随后 storage:BlockManagerMaster.md#removeBlock[从 `BlockManagerMaster` 中移除该数据块]，并直接返回。

!!! note
    [IndirectTaskResult](TaskResult.md#IndirectTaskResult) 需要经过两次反序列化才能得到最终的任务结果，其中第一次使用 <<serializer, serializer>> 得到 `DirectTaskResult`。相比之下，`DirectTaskResult` 任务结果只需反序列化一次。

如果没有抛出异常，`enqueueSuccessfulTask` 会 scheduler:TaskSchedulerImpl.md#handleSuccessfulTask[通知 `TaskSchedulerImpl` 任务 `tid` 已完成且已收到任务结果]。

出现 `ClassNotFoundException` 时，会 scheduler:TaskSetManager.md#abort[中止 `TaskSet`]，并给出错误消息 `ClassNotFound with classloader: [loader]`；出现其他非致命异常时，会记录如下 ERROR 日志，然后 scheduler:TaskSetManager.md#abort[中止 `TaskSet`]。

```text
Exception while getting task result
```

请求 `TaskSchedulerImpl` [处理任务状态更新](TaskSchedulerImpl.md#statusUpdate)且任务已成功完成时，会使用 `enqueueSuccessfulTask`。

=== [[enqueueFailedTask]] 反序列化 TaskFailedReason 并通知 TaskSchedulerImpl：`enqueueFailedTask` 方法

[source, scala]
----
enqueueFailedTask(
  taskSetManager: TaskSetManager,
  tid: Long,
  taskState: TaskState.TaskState,
  serializedData: ByteBuffer): Unit
----

`enqueueFailedTask` 向 <<getTaskResultExecutor, 异步任务执行器 `task-result-getter`>> 提交一个异步任务。该任务先尝试使用内部的线程本地变量 <<serializer, serializer>> 从 `serializedData` 中反序列化出 `TaskFailedReason`，然后 scheduler:TaskSchedulerImpl.md#handleFailedTask[通知 `TaskSchedulerImpl` 原任务已失败]。

出现任何 `ClassNotFoundException` 时，都会记录如下 ERROR 日志，但不会中断 `enqueueFailedTask` 的流程：

```
ERROR Could not deserialize TaskEndReason: ClassNotFound with classloader [loader]
```

NOTE: scheduler:TaskSchedulerImpl.md#statusUpdate[`TaskSchedulerImpl` 收到任务失败的通知，即任务处于 `FAILED`、`KILLED` 或 `LOST` 状态] 时，会调用 `enqueueFailedTask`。

=== [[settings]] 设置

.Spark 属性
[cols="1,1,2",options="header",width="100%"]
|===
| Spark 属性 | 默认值 | 说明
| [[spark_resultGetter_threads]] `spark.resultGetter.threads` | `4` | `TaskResultGetter` 的线程数。
|===

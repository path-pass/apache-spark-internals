== [[TaskInfo]] TaskInfo

`TaskInfo` 记录 scheduler:TaskSet.md[TaskSet] 中某次正在运行的任务尝试的相关信息。

以下情况会创建 `TaskInfo`：

* scheduler:TaskSetManager.md#resourceOffer[`TaskSetManager` 根据资源 offer 从队列中取出待执行的任务] 并把它记录为运行中时

* TaskUIData 执行 `dropInternalAndSQLAccumulables` 时

* 使用 JsonProtocol 工具 spark-history-server:JsonProtocol.md#taskInfoFromJson[根据 JSON 重新创建任务详情] 时

NOTE: 早在 2012 年 6 月 7 日，`TaskInfo` 随提交 63051dd2bcc4bf09d413ff7cf89a37967edc33ba 首次合并进 Apache Spark 时，它属于 `spark.scheduler.mesos` 包。注意包名中的“Mesos”，可见当时 Spark 和 Mesos 相互影响之深。

[[internal-registries]]
.TaskInfo 的内部注册表与计数器
[cols="1,2",options="header",width="100%"]
|===
| 名称
| 说明

| [[finishTime]] `finishTime`
| `TaskInfo` 被 <<markFinished, 标记为已结束>> 的时间。

使用场景……FIXME
|===

=== [[creating-instance]] 创建 TaskInfo 实例

创建 `TaskInfo` 需要以下参数：

* [[taskId]] 任务 ID
* [[index]] 任务在其 scheduler:TaskSet.md[TaskSet] 中的索引，不一定等于该任务正在计算的 RDD 分区的 ID。
* [[attemptNumber]] 任务尝试 ID
* [[launchTime]] 从队列中取出任务以供执行的时间
* [[executorId]] 作为资源提供给该任务、供其运行的 executor
* [[host]] <<executorId, executor>> 所在的主机
* [[taskLocality]] scheduler:TaskSchedulerImpl.md#TaskLocality[TaskLocality]，即任务的本地性偏好
* [[speculative]] 任务是否为推测执行任务的标志

`TaskInfo` 会初始化 <<internal-registries, 内部注册表和计数器>>。

=== [[markFinished]] 把任务标记为已结束（无论成功与否）：`markFinished` 方法

[source, scala]
----
markFinished(state: TaskState, time: Long = System.currentTimeMillis): Unit
----

`markFinished` 把输入的 `time` 记录为 <<finishTime, finishTime>>。

如果输入的 `state` 为 `FAILED`，`markFinished` 把 `TaskInfo` 标记为 <<failed, 失败>>；如果 `state` 为 `KILLED`，则标记为 <<killed, 已杀死>>。

NOTE: `TaskSetManager` 收到任务已 scheduler:TaskSetManager.md#handleSuccessfulTask[成功完成] 或已 scheduler:TaskSetManager.md#handleFailedTask[失败] 的通知时，会使用 `markFinished`。

# TaskInfo { #TaskInfo }

`TaskInfo` 记录 [TaskSet](TaskSet.md) 中某次正在运行的任务尝试的相关信息。

以下情况会创建 `TaskInfo`：

* [`TaskSetManager` 根据资源 offer 从队列中取出待执行的任务](TaskSetManager.md#resourceOffer)并把它记录为运行中时

* TaskUIData 执行 `dropInternalAndSQLAccumulables` 时

* 使用 JsonProtocol 工具[根据 JSON 重新创建任务详情](../history-server/JsonProtocol.md)时

!!! note

    早在 2012 年 6 月 7 日，`TaskInfo` 随提交 63051dd2bcc4bf09d413ff7cf89a37967edc33ba 首次合并进 Apache Spark 时，它属于 `spark.scheduler.mesos` 包。注意包名中的“Mesos”，可见当时 Spark 和 Mesos 相互影响之深。

<span id="internal-registries"></span>

**TaskInfo 的内部注册表与计数器**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="finishTime"></span> `finishTime`

</td>
<td markdown="block">

`TaskInfo` 被[标记为已结束](#markFinished)的时间。

使用场景……FIXME

</td>
</tr>
</table>

## 创建 TaskInfo 实例 { #creating-instance }

创建 `TaskInfo` 需要以下参数：

* <span id="taskId"></span> 任务 ID
* <span id="index"></span> 任务在其 [TaskSet](TaskSet.md) 中的索引，不一定等于该任务正在计算的 RDD 分区的 ID。
* <span id="attemptNumber"></span> 任务尝试 ID
* <span id="launchTime"></span> 从队列中取出任务以供执行的时间
* <span id="executorId"></span> 作为资源提供给该任务、供其运行的 executor
* <span id="host"></span> [executor](#executorId) 所在的主机
* <span id="taskLocality"></span> [TaskLocality](TaskSchedulerImpl.md#TaskLocality)，即任务的本地性偏好
* <span id="speculative"></span> 任务是否为推测执行任务的标志

`TaskInfo` 会初始化[内部注册表和计数器](#internal-registries)。

## 把任务标记为已结束（无论成功与否）：`markFinished` 方法 { #markFinished }

```scala
markFinished(state: TaskState, time: Long = System.currentTimeMillis): Unit
```

`markFinished` 把输入的 `time` 记录为 [finishTime](#finishTime)。

如果输入的 `state` 为 `FAILED`，`markFinished` 把 `TaskInfo` 标记为失败；如果 `state` 为 `KILLED`，则标记为已杀死。

!!! note

    `TaskSetManager` 收到任务已[成功完成](TaskSetManager.md)或已[失败](TaskSetManager.md)的通知时，会使用 `markFinished`。

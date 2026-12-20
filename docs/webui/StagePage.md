# StagePage { #stagepage }

`StagePage` 是 [StagesTab](StagesTab.md) 的一个 [WebUIPage](WebUIPage.md)。

![Details for Stage](../images/webui/spark-webui-stage-details.png)

## 创建实例 { #creating-instance }

创建 `StagePage` 需要以下参数：

* <span id="parent"> 父 [StagesTab](StagesTab.md)
* <span id="store"> [AppStatusStore](../status/AppStatusStore.md)

## <span id="prefix"> URL 前缀 { #url-prefix }

`StagePage` 使用 [URL 前缀](WebUIPage.md#prefix) `stage`。

## <span id="render"> 渲染页面 { #rendering-page }

```scala
render(
  request: HttpServletRequest): Seq[Node]
```

`render` 是 [WebUIPage](WebUIPage.md#render) 抽象的一部分。

---

`render` 需要请求参数 `id` 和 `attempt`。

`render`……FIXME

## Tasks Section { #tasks-section }

![Tasks Section](../images/webui/spark-webui-stage-tasks.png)

## Summary Metrics for Completed Tasks in Stage { #summary-metrics-for-completed-tasks-in-stage }

指标汇总表仅显示给定阶段中以 `SUCCESS` 状态结束且有可用指标的任务的统计数据。

![Summary Metrics for Completed Tasks in Stage](../images/webui/spark-webui-stage-summary-metrics-tasks.png)

第 1 行是 **Duration**，包含基于 `executorRunTime` 的分位数。

第 2 行是可选的 **Scheduler Delay**，包括把任务从调度器发送到 executor 的时间，以及把任务结果从 executor 发回调度器的时间。它默认不启用，要在摘要表中显示它，需要勾选 **Show Additional Metrics** 下的复选框 **Scheduler Delay**。

第 3 行是可选的 **Task Deserialization Time**，包含基于任务指标 `executorDeserializeTime` 的分位数。它默认不启用，要在摘要表中显示它，需要勾选 **Show Additional Metrics** 下的复选框 **Task Deserialization Time**。

第 4 行是 **GC Time**，即任务运行期间 executor 因 Java 垃圾回收而暂停的时间（使用任务指标 `jvmGCTime`）。

第 5 行是可选的 **Result Serialization Time**，即在 executor 上把任务结果发回 driver 之前序列化该结果所花的时间（使用任务指标 `resultSerializationTime`）。它默认不启用，要在摘要表中显示它，需要勾选 **Show Additional Metrics** 下的复选框 *Result Serialization Time*。

第 6 行是可选的 **Getting Result Time**，即 driver 从 worker 拉取任务结果所花的时间。它默认不启用，要在摘要表中显示它，需要勾选 **Show Additional Metrics** 下的复选框 **Getting Result Time**。

第 7 行是可选的 **Peak Execution Memory**，即 shuffle、聚合和连接期间创建的内部数据结构的峰值大小之和（使用任务指标 `peakExecutionMemory`）。

如果阶段有输入，第 8 行是 **Input Size / Records**，即从 Hadoop 或 Spark 存储读取的字节数和记录数（使用任务指标 `inputMetrics.bytesRead` 和 `inputMetrics.recordsRead`）。

如果阶段有输出，第 9 行是 **Output Size / Records**，即写入 Hadoop 或 Spark 存储的字节数和记录数（使用任务指标 `outputMetrics.bytesWritten` 和 `outputMetrics.recordsWritten`）。

如果阶段有 shuffle 读取，表中会再多出三行。第一行是 **Shuffle Read Blocked Time**，即任务阻塞等待从远程机器读取 shuffle 数据的时间（使用任务指标 `shuffleReadMetrics.fetchWaitTime`）。下一行是 **Shuffle Read Size / Records**，即读取的 shuffle 字节总数和记录总数（包括本地读取的数据和从远程 executor 读取的数据，使用任务指标 `shuffleReadMetrics.totalBytesRead` 和 `shuffleReadMetrics.recordsRead`）。最后一行是 **Shuffle Remote Reads**，即从远程 executor 读取的 shuffle 字节总数（这部分数据占 shuffle 读取总量的一部分，其余 shuffle 数据从本地读取），使用任务指标 `shuffleReadMetrics.remoteBytesRead`。

如果阶段有 shuffle 写入，接下来的一行是 **Shuffle Write Size / Records**（使用任务指标 [shuffleWriteMetrics.bytesWritten](../executor/ShuffleWriteMetrics.md#bytesWritten) 和 [shuffleWriteMetrics.recordsWritten](../executor/ShuffleWriteMetrics.md#recordsWritten)）。

如果该阶段发生了溢写，接下来的两行是 **Shuffle spill（memory）**（使用任务指标 `memoryBytesSpilled`）和 **Shuffle spill（disk）**（使用任务指标 `diskBytesSpilled`）。

## DAG Visualization { #dag-visualization }

![DAG Visualization](../images/webui/spark-webui-stage-dagvisualization.png)

## Event Timeline { #event-timeline }

![Event Timeline](../images/webui/spark-webui-stage-eventtimeline.png)

## Stage Task and Shuffle Stats { #stage-task-and-shuffle-stats }

![Stage Task and Shuffle Stats](../images/webui/spark-webui-stage-header.png)

## Aggregated Metrics by Executor { #aggregated-metrics-by-executor }

表格 `ExecutorTable` 显示以下列：

* Executor ID
* Address
* Task Time
* Total Tasks
* Failed Tasks
* Killed Tasks
* Succeeded Tasks
* （可选）Input Size / Records（仅当阶段有输入时）
* （可选）Output Size / Records（仅当阶段有输出时）
* （可选）Shuffle Read Size / Records（仅当该阶段的 shuffle 读取字节数大于零时）
* （可选）Shuffle Write Size / Records（仅当该阶段的 shuffle 写入字节数大于零时）
* （可选）Shuffle Spill（Memory）（仅当该阶段的内存溢写字节数大于零时）
* （可选）Shuffle Spill（Disk）（仅当该阶段溢写到磁盘的字节数大于零时）

![Aggregated Metrics by Executor](../images/webui/spark-webui-stage-aggregated-metrics-by-executor.png)

它从 `StageUIData`（针对该阶段及阶段尝试 ID）获取 `executorSummary`，并为每个 executor 创建一行。

## Accumulators { #accumulators }

阶段页面显示[命名累加器](../accumulators/index.md#named)表格（仅当存在命名累加器时），其中包含累加器的名称和值。

![Accumulators Section](../images/webui/spark-webui-stage-accumulators.png)

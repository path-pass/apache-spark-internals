<style>
code {
  white-space : pre-wrap !important;
}
</style>

# BarrierJobSlotsNumberCheckFailed

`BarrierJobSlotsNumberCheckFailed` 是一种 [BarrierJobAllocationFailed](BarrierJobAllocationFailed.md)，其[异常消息](BarrierJobAllocationFailed.md#message)如下：

```text
[SPARK-24819]: Barrier execution mode does not allow run a barrier stage that requires more slots than the total number of slots in the cluster currently.
Please init a new cluster with more resources(e.g. CPU, GPU) or repartition the input RDD(s) to reduce the number of slots required to run this barrier stage.
```

`DAGScheduler` [处理 JobSubmitted 事件](../scheduler/DAGScheduler.md#handleJobSubmitted)时可能抛出 `BarrierJobSlotsNumberCheckFailed`。

## 创建实例 { #creating-instance }

创建 `BarrierJobSlotsNumberCheckFailed` 需要以下参数：

* <span id="requiredConcurrentTasks"> 所需的并发任务数（取决于[屏障 RDD](../rdd/RDD.md#isBarrier) 的[分区数](../rdd/RDD.md#getNumPartitions)）
* <span id="maxConcurrentTasks"> 最大并发任务数（取决于所使用的 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md)）

以下情况会创建 `BarrierJobSlotsNumberCheckFailed`：

* `SparkCoreErrors` 执行 [numPartitionsGreaterThanMaxNumConcurrentTasksError](../SparkCoreErrors.md#numPartitionsGreaterThanMaxNumConcurrentTasksError) 时

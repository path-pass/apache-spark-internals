# BarrierJobAllocationFailed

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`BarrierJobAllocationFailed` 是一种 `SparkException`。提交带有 barrier 阶段的作业时，如果没有通过必要的检查，就会抛出它的某个子类。

## 创建实例 { #creating-instance }

创建 `BarrierJobAllocationFailed` 需要以下参数：

* <span id="message"> 错误消息

Spark 不直接创建 `BarrierJobAllocationFailed`，只创建它的[子类](#implementations)。

## 子类 { #implementations }

异常 | 抛出的原因
-----|-----------
<span id="BarrierJobUnsupportedRDDChainException"> `BarrierJobUnsupportedRDDChainException` | barrier 阶段中的 RDD 链不受支持：同一阶段内某个 RDD 的分区数与该阶段的任务数不同，或某个 RDD 直接依赖多个 barrier RDD
<span id="BarrierJobRunWithDynamicAllocationException"> `BarrierJobRunWithDynamicAllocationException` | 启用了动态资源分配
[BarrierJobSlotsNumberCheckFailed](BarrierJobSlotsNumberCheckFailed.md) | 所需的槽位数超过集群当前的总槽位数

[DAGScheduler](../scheduler/DAGScheduler.md) 创建 `ShuffleMapStage` 和 `ResultStage` 时会执行这些检查。

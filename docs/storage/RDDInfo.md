# RDDInfo { #rddinfo }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`RDDInfo` 保存一个 [RDD](../rdd/RDD.md) 的描述信息和缓存用量，用于事件日志、Web UI 和开发者 API。

## 创建实例 { #creating-instance }

创建 `RDDInfo` 需要以下参数：

* <span id="id"> RDD ID
* <span id="name"> RDD 名称
* <span id="numPartitions"> 分区数
* <span id="storageLevel"> [StorageLevel](StorageLevel.md)
* <span id="isBarrier"> `isBarrier` 标志
* <span id="parentIds"> 父 RDD 的 ID
* <span id="callSite"> 调用位置（默认：空）
* <span id="scope"> `RDDOperationScope`（默认：未定义）
* <span id="outputDeterministicLevel"> 输出的确定性级别（默认：`DETERMINATE`）

以下情况会创建 `RDDInfo`：

* 使用 `RDDInfo` 工具[从 RDD 创建](#fromRdd)时
* `JsonProtocol` 从 JSON 还原事件时

## 从 RDD 创建 { #fromRdd }

```scala
fromRdd(
  rdd: RDD[_]): RDDInfo
```

`fromRdd` 用给定 RDD 的信息创建一个 `RDDInfo`。如果 RDD 没有名称，则使用它的类名。

`callSite` 默认为短格式；启用配置属性 `spark.eventLog.longForm.enabled` 时为长格式。

以下情况会使用 `fromRdd`：

* 使用 `StageInfo` 工具执行 [fromStage](../scheduler/StageInfo.md#fromStage) 时
* 调用 `SparkContext` 的 `getRDDStorageInfo` 时

## 缓存用量 { #isCached }

`RDDInfo` 用以下可变属性记录缓存用量，初始值都是 `0`：

* <span id="numCachedPartitions"> `numCachedPartitions`：已缓存的分区数
* <span id="memSize"> `memSize`：占用的内存大小
* <span id="diskSize"> `diskSize`：占用的磁盘大小

`isCached` 在 `memSize` 与 `diskSize` 之和大于 `0`、且 `numCachedPartitions` 大于 `0` 时为 `true`。

调用 `SparkContext` 的 `getRDDStorageInfo` 时，会从 [AppStatusStore](../status/AppStatusStore.md) 读取并设置这些属性，然后只返回已缓存的 RDD。

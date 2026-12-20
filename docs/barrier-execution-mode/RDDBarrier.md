# RDDBarrier

`RDDBarrier` 是对 [RDD](#rdd) 的包装，提供两个自定义的 map 转换操作：

* [mapPartitions](#mapPartitions)
* [mapPartitionsWithIndex](#mapPartitionsWithIndex)

与普通的 [RDD.mapPartitions](../rdd/RDD.md#mapPartitions) 转换不同，`RDDBarrier` 的转换会创建启用了 [isFromBarrier](../rdd/MapPartitionsRDD.md#isFromBarrier) 标志的 [MapPartitionsRDD](../rdd/MapPartitionsRDD.md)。

`RDDBarrier`（记录类型为 `T`）会把当前阶段标记为[屏障执行模式](index.md)下的[屏障阶段](index.md#barrier-stage)。

## 创建实例 { #creating-instance }

创建 `RDDBarrier` 需要以下参数：

* <span id="rdd"> [RDD](../rdd/RDD.md)（记录类型为 `T`）

以下情况会创建 `RDDBarrier`：

* 使用 [RDD.barrier](../rdd/RDD.md#barrier) 转换时

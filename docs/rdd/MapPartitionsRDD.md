# MapPartitionsRDD { #mappartitionsrdd }

`MapPartitionsRDD[U, T]` 是一种 [RDD](RDD.md)，用[分区函数](#f)把输入的 `T` 记录转换（*映射*）为 `U`。

`MapPartitionsRDD` 是一种对[父 RDD](#prev) 恰好有一个[一对一窄依赖](NarrowDependency.md#OneToOneDependency)的 [RDD](RDD.md)。

## 创建实例 { #creating-instance }

创建 `MapPartitionsRDD` 需要以下参数：

* <span id="prev"> 父 [RDD](RDD.md)（`RDD[T]`）
* <span id="f"> 分区函数
* <span id="preservesPartitioning"> 标志 `preservesPartitioning`
* [标志 isFromBarrier](#isFromBarrier)
* <span id="isOrderSensitive"> 标志 `isOrderSensitive`

以下情况会创建 `MapPartitionsRDD`：

* 调用 `PairRDDFunctions` 的 [mapValues](PairRDDFunctions.md#mapValues) 和 [flatMapValues](PairRDDFunctions.md#flatMapValues) 时
* 调用 `RDD` 的 [map](RDD.md#map)、[flatMap](RDD.md#flatMap)、[filter](RDD.md#filter)、[glom](RDD.md#glom)、[mapPartitions](RDD.md#mapPartitions)、[mapPartitionsWithIndexInternal](RDD.md#mapPartitionsWithIndexInternal)、[mapPartitionsInternal](RDD.md#mapPartitionsInternal)、[mapPartitionsWithIndex](RDD.md#mapPartitionsWithIndex) 时
* 调用 `RDDBarrier` 的 [mapPartitions](../barrier-execution-mode/RDDBarrier.md#mapPartitions)、[mapPartitionsWithIndex](../barrier-execution-mode/RDDBarrier.md#mapPartitionsWithIndex) 时

## 屏障 RDD { #barrier-rdd }

在[屏障执行模式](../barrier-execution-mode/index.md)下，`MapPartitionsRDD` 可以是[屏障 RDD](RDD.md#isBarrier)。

### 标志 isFromBarrier { #isFromBarrier }

[创建](#creating-instance) `MapPartitionsRDD` 时可以传入标志 `isFromBarrier`。

标志 `isFromBarrier` 默认关闭（`false`），只能通过 [RDDBarrier](../barrier-execution-mode/RDDBarrier.md) 的转换操作打开（`true`）：

* [RDDBarrier.mapPartitions](../barrier-execution-mode/RDDBarrier.md#mapPartitions)
* [RDDBarrier.mapPartitionsWithIndex](../barrier-execution-mode/RDDBarrier.md#mapPartitionsWithIndex)

### isBarrier_ { #isBarrier_ }

??? note "RDD"

    ```scala
    isBarrier_ : Boolean
    ```

    `isBarrier_` 是 [RDD](RDD.md#isBarrier_) 抽象的一部分。

如果这个 `MapPartitionsRDD` 的 [isFromBarrier](#isFromBarrier) 为真，或者任一[父 RDD](Dependency.md#rdd) 的 [isBarrier](RDD.md#isBarrier) 为真，`isBarrier_` 就为 `true`，否则为 `false`。

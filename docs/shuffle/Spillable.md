# Spillable { #spillable }

`Spillable` 是对 [MemoryConsumer](../memory/MemoryConsumer.md) 抽象的[扩展](#contract)，供[可溢写集合](#implementations)使用，使其能够[溢写到磁盘](#spill)。

`Spillable[C]` 是一个参数化类型，`C` 表示（部分）合并值的类型。

## 契约 { #contract }

### <span id="forceSpill"> forceSpill { #forcespill }

```scala
forceSpill(): Boolean
```

强制把当前的内存集合溢写到磁盘，以释放内存。

调用 `Spillable` 的 [spill](#spill) 时使用

### <span id="spill"> spill { #spill }

```scala
spill(
  collection: C): Unit
```

把当前的内存集合溢写到磁盘，并释放内存。

以下情况会使用：

* 调用 `ExternalAppendOnlyMap` 的 [forceSpill](ExternalAppendOnlyMap.md#forceSpill) 时
* 请求 `Spillable` [在必要时溢写到磁盘](#maybeSpill)时

## 实现 { #implementations }

* [ExternalAppendOnlyMap](ExternalAppendOnlyMap.md)
* [ExternalSorter](ExternalSorter.md)

## <span id="myMemoryThreshold"> 内存阈值 { #memory-threshold }

`Spillable` 根据内存阈值（以字节为单位）决定何时[溢写到磁盘](#maybeSpill)。

当内存集合的大小超过阈值时，`Spillable` 会尝试申请更多内存。如果没有拿到全部所需内存，`Spillable` 就会溢写到磁盘。

内存阈值的初始值是配置属性 [spark.shuffle.spill.initialMemoryThreshold](#initialMemoryThreshold) 的值；每次 `Spillable` [判断是否需要溢写到磁盘](#maybeSpill)时，如果成功申请到所需内存，阈值就会增大。请求[释放全部内存](#releaseMemory)时，阈值恢复为[初始值](#initialMemoryThreshold)。

调用 `Spillable` 的 [spill](#spill) 和 [releaseMemory](#releaseMemory) 时使用。

## 创建实例 { #creating-instance }

创建 `Spillable` 需要以下参数：

* <span id="taskMemoryManager"> [TaskMemoryManager](../memory/TaskMemoryManager.md)

??? note "抽象类"
    `Spillable` 是一个抽象类，不能直接创建。创建[具体的 Spillable 实现](#implementations)时，会间接创建它。

## 配置属性 { #configuration-properties }

### <span id="numElementsForceSpillThreshold"> spark.shuffle.spill.numElementsForceSpillThreshold { #sparkshufflespillnumelementsforcespillthreshold }

调用 `Spillable` 的 [maybeSpill](#maybeSpill) 时，它会根据配置属性 [spark.shuffle.spill.numElementsForceSpillThreshold](../configuration-properties.md#spark.shuffle.spill.numElementsForceSpillThreshold) 强制把内存中的对象溢写到磁盘。

### <span id="initialMemoryThreshold"> spark.shuffle.spill.initialMemoryThreshold { #sparkshufflespillinitialmemorythreshold }

`Spillable` 把配置属性 [spark.shuffle.spill.initialMemoryThreshold](../configuration-properties.md#spark.shuffle.spill.initialMemoryThreshold) 作为集合大小的初始阈值，也就是正常运行所需的最小内存。

调用 `Spillable` 的 [spill](#spill) 和 [releaseMemory](#releaseMemory) 时会使用它。

## <span id="releaseMemory"> 释放全部内存 { #releasing-all-memory }

```scala
releaseMemory(): Unit
```

`releaseMemory`……FIXME

以下情况会使用 `releaseMemory`：

* 调用 `ExternalAppendOnlyMap` 的 [freeCurrentMap](ExternalAppendOnlyMap.md#freeCurrentMap) 时
* 调用 `ExternalSorter` 的 [stop](ExternalSorter.md#stop) 时
* 调用 `Spillable` 的 [maybeSpill](#maybeSpill) 或 [spill](#spill)，且确实发生了磁盘溢写时

## <span id="spill"> 把内存集合溢写到磁盘（以释放内存） { #spilling-in-memory-collection-to-disk-to-release-memory }

```scala
spill(
  collection: C): Unit
```

`spill` 把给定的内存集合溢写到磁盘，以释放内存。

以下情况会使用 `spill`：

* 调用 `ExternalAppendOnlyMap` 的 [forceSpill](ExternalAppendOnlyMap.md#forceSpill) 时
* 调用 `Spillable` 的 [maybeSpill](#maybeSpill) 时

## <span id="forceSpill"> forceSpill { #forcespill_1 }

```scala
forceSpill(): Boolean
```

`forceSpill` 强制把 Spillable 溢写到磁盘，以释放内存。

请求 `Spillable` [把内存集合溢写到磁盘](#spill)时会使用 `forceSpill`。

## <span id="maybeSpill"> 在必要时溢写到磁盘 { #spilling-to-disk-if-necessary }

```scala
maybeSpill(
  collection: C,
  currentMemory: Long): Boolean
```

`maybeSpill`……FIXME

以下情况会使用 `maybeSpill`：

* 调用 `ExternalAppendOnlyMap` 的 [insertAll](ExternalAppendOnlyMap.md#insertAll) 时
* 请求 `ExternalSorter` [在必要时尝试把内存集合溢写到磁盘](ExternalSorter.md#maybeSpillCollection)时

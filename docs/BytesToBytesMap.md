# BytesToBytesMap { #bytestobytesmap }

`BytesToBytesMap` 是一种支持[溢写](#spill)的[内存消费者](memory/MemoryConsumer.md)。

!!! note "Spark SQL"
    在 [Spark SQL]({{ book.spark_sql }}) 中，只有以下组件使用 `BytesToBytesMap`：

    * [UnsafeFixedWidthAggregationMap]({{ book.spark_sql }}/UnsafeFixedWidthAggregationMap)
    * [UnsafeHashedRelation]({{ book.spark_sql }}/UnsafeHashedRelation)

## 创建实例 { #creating-instance }

创建 `BytesToBytesMap` 需要以下参数：

* <span id="taskMemoryManager"> [TaskMemoryManager](memory/TaskMemoryManager.md)
* <span id="blockManager"> [BlockManager](storage/BlockManager.md)
* <span id="serializerManager"> [SerializerManager](serializer/SerializerManager.md)
* <span id="initialCapacity"> 初始容量
* <span id="loadFactor"> 负载因子（默认值：`0.5`）
* <span id="pageSizeBytes"> 页大小（字节）

以下情况会创建 `BytesToBytesMap`：

* 创建 `UnsafeFixedWidthAggregationMap`（[Spark SQL]({{ book.spark_sql }}/UnsafeFixedWidthAggregationMap)）时
* 创建 `UnsafeHashedRelation`（[Spark SQL]({{ book.spark_sql }}/UnsafeHashedRelation)）时

## <span id="destructiveIterator"> 破坏性 MapIterator { #destructive-mapiterator }

```java
MapIterator destructiveIterator
```

`BytesToBytesMap` 定义了一个指向“破坏性”`MapIterator` 的引用（如果曾为 `UnsafeFixedWidthAggregationMap`（[Spark SQL]({{ book.spark_sql }}/UnsafeFixedWidthAggregationMap#mapLocationIterator)）创建过）。

引用 `destructiveIterator` 有两种状态：

* [创建](#creating-instance) `BytesToBytesMap` 时，初始为未定义（`null`）
* 如果已[创建](#destructiveIterator)，则为该 `MapIterator`

### <span id="destructiveIterator"> 创建破坏性 MapIterator { #creating-destructive-mapiterator }

```scala
MapIterator destructiveIterator()
```

`destructiveIterator` 执行 [updatePeakMemoryUsed](#updatePeakMemoryUsed)，然后用以下内容创建一个 `MapIterator`：

* 记录数为 [numValues](#numValues)
* 一个新的 `Location`
* 启用破坏性标志（`true`）

---

以下情况会使用 `destructiveIterator`：

* 创建 `UnsafeFixedWidthAggregationMap`（[Spark SQL]({{ book.spark_sql }}/UnsafeFixedWidthAggregationMap#mapLocationIterator)）时

## <span id="spill"> 溢写 { #spilling }

```java
long spill(
  long size,
  MemoryConsumer trigger)
```

`spill` 是 [MemoryConsumer](memory/MemoryConsumer.md#spill) 抽象的一部分。

---

只有当给定的 [MemoryConsumer](memory/MemoryConsumer.md) 不是该 `BytesToBytesMap`，且已使用[破坏性 MapIterator](#destructiveIterator) 时，`spill` 才会调用该破坏性 `MapIterator` 的 `spill`，溢写给定的 `size` 字节。

如果 `trigger` 就是该 `BytesToBytesMap`，或者没有正在使用的 [destructiveIterator](#destructiveIterator)，`spill` 返回 `0`；否则返回 [destructiveIterator](#destructiveIterator) 实际释放的字节数。

## <span id="numValues"> numValues { #numvalues }

调用 [reset](#reset) 后，计数器 `numValues` 为 `0`。

调用 `Location` 的 `append` 时，`numValues` 会加一

`numValues` 永远不会大于该 `BytesToBytesMap` 的最大容量或 [growthThreshold](#growthThreshold)。

## <span id="MAX_CAPACITY"> 最大容量 { #maximum-capacity }

`BytesToBytesMap` 最多支持 `1 << 29` 个键。

[创建](#creating-instance)时，`BytesToBytesMap` 会确保 [initialCapacity](#initialCapacity) 不超过该值。

## <span id="allocate"> 分配内存 { #allocating-memory }

```java
void allocate(
  int capacity)
```

`allocate`……FIXME

---

以下情况会使用 `allocate`：

* [创建](#creating-instance) `BytesToBytesMap`，以及调用其 [reset](#reset)、[growAndRehash](#growAndRehash) 时

## <span id="growAndRehash"> 扩容并重新哈希 { #growing-memory-and-rehashing }

```java
void growAndRehash()
```

`growAndRehash`……FIXME

---

以下情况会使用 `growAndRehash`：

* 调用 `Location` 的 `append`（为某个键追加新值）时

<!---
## Review Me

== [[serializerManager]] SerializerManager

BytesToBytesMap is given a serializer:SerializerManager.md[SerializerManager] when <<creating-instance, created>>.

BytesToBytesMap uses the SerializerManager when (MapIterator is) requested to advanceToNextPage (to request UnsafeSorterSpillWriter for a memory:UnsafeSorterSpillWriter.md#getReader[UnsafeSorterSpillReader]).

== [[spillWriters]] UnsafeSorterSpillWriters

BytesToBytesMap manages UnsafeSorterSpillWriter.md[UnsafeSorterSpillWriters].

BytesToBytesMap registers a new UnsafeSorterSpillWriter when requested to <<spill, spill>>.

BytesToBytesMap uses the UnsafeSorterSpillWriters when:

* <<free, Freeing Up Allocated Memory>>

* FIXME

== [[allocate]] Allocating

[source, java]
----
void allocate(
  int capacity)
----

allocate uses the input capacity to compute a number that is a power of 2 and greater or equal than capacity, but not greater than <<MAX_CAPACITY, maximum supported capacity>>. The computed number is at least 64.

[source,scala]
----
def _c(capacity: Int) = {
  import org.apache.spark.unsafe.array.ByteArrayMethods
  val MAX_CAPACITY = (1 << 29)
  Math.max(Math.min(MAX_CAPACITY, ByteArrayMethods.nextPowerOf2(capacity)), 64)
}
----

allocate MemoryConsumer.md#allocateArray[allocates an array] twice as big as the power-of-two capacity and fills it all with 0s.

allocate initializes the <<growthThreshold, growthThreshold>> and <<mask, mask>> internal properties.

allocate requires that the input capacity is positive.

allocate is used when...FIXME
-->

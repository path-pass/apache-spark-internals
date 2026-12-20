# MemoryManager { #memorymanager }

`MemoryManager` 是[内存管理器](#implementations)的[抽象](#contract)，这些内存管理器可以在任务（[TaskMemoryManager](TaskMemoryManager.md#memoryManager)）与存储（[BlockManager](../storage/BlockManager.md#memoryManager)）之间共享可用内存。

![MemoryManager 与核心服务](../images/memory/MemoryManager.png)

`MemoryManager` 把分配到的内存划分为两个区域：

* **执行内存**：用于 shuffle、join、排序和聚合

* **存储内存**：用于缓存内部数据，并在 Spark 节点之间传递这些数据，有[堆内](#onHeapStorageMemoryPool)和[堆外](#offHeapStorageMemoryPool)两种模式

创建 [BlockManager](../storage/BlockManager.md#memoryManager)（以及 [MemoryStore](../storage/MemoryStore.md#memoryManager)）和 [TaskMemoryManager](TaskMemoryManager.md#memoryManager) 时会使用 `MemoryManager`。

## 契约 { #contract }

### <span id="acquireExecutionMemory"> 为任务获取执行内存 { #acquiring-execution-memory-for-task }

```scala
acquireExecutionMemory(
  numBytes: Long,
  taskAttemptId: Long,
  memoryMode: MemoryMode): Long
```

以下情况会使用：

* 请求 `TaskMemoryManager` [获取执行内存](TaskMemoryManager.md#acquireExecutionMemory)时

### <span id="acquireStorageMemory"> 为数据块获取存储内存 { #acquiring-storage-memory-for-block }

```scala
acquireStorageMemory(
  blockId: BlockId,
  numBytes: Long,
  memoryMode: MemoryMode): Boolean
```

以下情况会使用：

* 调用 `MemoryStore` 的 [putBytes](../storage/MemoryStore.md#putBytes) 和 [putIterator](../storage/MemoryStore.md#putIterator) 时

### <span id="acquireUnrollMemory"> 为数据块获取展开内存 { #acquiring-unroll-memory-for-block }

```scala
acquireUnrollMemory(
  blockId: BlockId,
  numBytes: Long,
  memoryMode: MemoryMode): Boolean
```

以下情况会使用：

* 调用 `MemoryStore` 的 [reserveUnrollMemoryForThisTask](../storage/MemoryStore.md#reserveUnrollMemoryForThisTask) 时

### <span id="maxOffHeapStorageMemory"> 可用堆外存储内存总量 { #total-available-off-heap-storage-memory }

```scala
maxOffHeapStorageMemory: Long
```

可能随时间变化

以下情况会使用：

* [创建](../storage/BlockManager.md#maxOffHeapMemory) `BlockManager` 时
* 从 `MemoryStore` 获取 [maxMemory](../storage/MemoryStore.md#maxMemory) 时

### <span id="maxOnHeapStorageMemory"> 可用堆内存储内存总量 { #total-available-on-heap-storage-memory }

```scala
maxOnHeapStorageMemory: Long
```

可能随时间变化

以下情况会使用：

* [创建](../storage/BlockManager.md#maxOnHeapMemory) `BlockManager` 时
* 从 `MemoryStore` 获取 [maxMemory](../storage/MemoryStore.md#maxMemory) 时

## 实现 { #implementations }

* [UnifiedMemoryManager](UnifiedMemoryManager.md)

## 创建实例 { #creating-instance }

创建 `MemoryManager` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="numCores"> CPU 核数
* <span id="onHeapStorageMemory"> 堆内存储内存的大小
* <span id="onHeapExecutionMemory"> 堆内执行内存的大小

??? note "抽象类"
    `MemoryManager` 是抽象类，不能直接创建。创建 MemoryManager 的[具体实现](#implementations)时，会间接创建它。

## 访问 MemoryManager { #SparkEnv }

在 driver 和 executor 上，都可以通过 [SparkEnv.memoryManager](../SparkEnv.md#memoryManager) 获取 `MemoryManager`。

```scala
import org.apache.spark.SparkEnv
val mm = SparkEnv.get.memoryManager
```

```scala
// MemoryManager is private[spark]
// the following won't work unless within org.apache.spark package
// import org.apache.spark.memory.MemoryManager
// assert(mm.isInstanceOf[MemoryManager])

// we have to revert to string comparision 😔
assert("UnifiedMemoryManager".equals(mm.getClass.getSimpleName))
```

## <span id="setMemoryStore"> 将 MemoryStore 与存储内存池关联 { #associating-memorystore-with-storage-memory-pools }

```scala
setMemoryStore(
  store: MemoryStore): Unit
```

`setMemoryStore` 请求[堆内](#onHeapStorageMemoryPool)和[堆外](#offHeapStorageMemoryPool)存储内存池[使用](StorageMemoryPool.md#setMemoryStore)给定的 [MemoryStore](../storage/MemoryStore.md)。

以下情况会使用 `setMemoryStore`：

* [创建](../storage/BlockManager.md#creating-instance) `BlockManager` 时

## 执行内存池 { #execution-memory-pools }

### <span id="onHeapExecutionMemoryPool"> 堆内 { #on-heap }

```scala
onHeapExecutionMemoryPool: ExecutionMemoryPool
```

[创建](#creating-instance) `MemoryManager` 时，它会为 `ON_HEAP` 内存模式创建一个 [ExecutionMemoryPool](ExecutionMemoryPool.md)，并立即调用其 [incrementPoolSize](MemoryPool.md#incrementPoolSize)，把池大小增加 [onHeapExecutionMemory](#onHeapExecutionMemory)。

### <span id="offHeapExecutionMemoryPool"> 堆外 { #off-heap }

```scala
offHeapExecutionMemoryPool: ExecutionMemoryPool
```

[创建](#creating-instance) `MemoryManager` 时，它会为 `OFF_HEAP` 内存模式创建一个 [ExecutionMemoryPool](ExecutionMemoryPool.md)，并立即调用其 [incrementPoolSize](MemoryPool.md#incrementPoolSize)，把池大小增加……FIXME

## 存储内存池 { #storage-memory-pools }

### <span id="onHeapStorageMemoryPool"> 堆内 { #on-heap_1 }

```scala
onHeapStorageMemoryPool: StorageMemoryPool
```

[创建](#creating-instance) `MemoryManager` 时，它会为 `ON_HEAP` 内存模式创建一个 [StorageMemoryPool](StorageMemoryPool.md)，并立即调用其 [incrementPoolSize](MemoryPool.md#incrementPoolSize)，把池大小增加 [onHeapExecutionMemory](#onHeapExecutionMemory)。

调用 `MemoryManager` 的 [setMemoryStore](#setMemoryStore) 时，会调用 `onHeapStorageMemoryPool` 的 [setMemoryStore](StorageMemoryPool.md#setMemoryStore)。

请求 `MemoryManager` [释放堆内存储内存](#releaseStorageMemory)时，会请求 `onHeapStorageMemoryPool` [释放内存](StorageMemoryPool.md#releaseMemory)。

请求 `MemoryManager` [释放全部存储内存](#releaseAllStorageMemory)时，会请求 `onHeapStorageMemoryPool` [释放全部内存](StorageMemoryPool.md#releaseAllMemory)。

以下情况会使用 `onHeapStorageMemoryPool`：

* 从 `MemoryManager` 获取 [storageMemoryUsed](#storageMemoryUsed) 和 [onHeapStorageMemoryUsed](#onHeapStorageMemoryUsed) 时
* 请求 `UnifiedMemoryManager` 获取堆内[执行](UnifiedMemoryManager.md#acquireExecutionMemory)内存和[存储](UnifiedMemoryManager.md#acquireStorageMemory)内存时

### <span id="offHeapStorageMemoryPool"> 堆外 { #off-heap_1 }

```scala
offHeapStorageMemoryPool: StorageMemoryPool
```

[创建](#creating-instance) `MemoryManager` 时，它会为 `OFF_HEAP` 内存模式创建一个 [StorageMemoryPool](StorageMemoryPool.md)，并立即调用其 [incrementPoolSize](MemoryPool.md#incrementPoolSize)，把池大小增加 [offHeapStorageMemory](#offHeapStorageMemory)。

调用 [setMemoryStore](#setMemoryStore) 时，`MemoryManager` 会请求这些 `MemoryPool` [使用给定的 MemoryStore](StorageMemoryPool.md#setMemoryStore)。

调用 [releaseStorageMemory](#releaseStorageMemory) 时，`MemoryManager` 会请求这些 `MemoryPool` [释放内存](StorageMemoryPool.md#releaseMemory)。

请求 `MemoryManager` [释放全部存储内存](#releaseAllStorageMemory)时，它会请求这些 `MemoryPool` [释放全部内存](StorageMemoryPool.md#releaseAllMemory)。

获取 [storageMemoryUsed](#storageMemoryUsed) 时，`MemoryManager` 会从这些 `MemoryPool` 获取 [memoryUsed](StorageMemoryPool.md#memoryUsed)。

以下情况会使用 `offHeapStorageMemoryPool`：

* 从 `MemoryManager` 获取 [offHeapStorageMemoryUsed](#offHeapStorageMemoryUsed) 时
* 请求 `UnifiedMemoryManager` 获取堆外[执行](UnifiedMemoryManager.md#acquireExecutionMemory)内存和[存储](UnifiedMemoryManager.md#acquireStorageMemory)内存时

## <span id="storageMemoryUsed"> 已用存储内存总量 { #total-storage-memory-used }

```scala
storageMemoryUsed: Long
```

`storageMemoryUsed` 是[堆内](#onHeapStorageMemoryPool)和[堆外](#offHeapStorageMemoryPool)存储内存池[已用内存](StorageMemoryPool.md#memoryUsed)之和。

以下情况会使用 `storageMemoryUsed`：

* 调用 `TaskMemoryManager` 的 [showMemoryUsage](TaskMemoryManager.md#showMemoryUsage) 时
* 调用 `MemoryStore` 的 [memoryUsed](../storage/MemoryStore.md#memoryUsed) 时

## <span id="tungstenMemoryMode"> MemoryMode { #memorymode }

```scala
tungstenMemoryMode: MemoryMode
```

`tungstenMemoryMode` 记录 Tungsten 内存是分配在 JVM 堆上，还是通过 `sun.misc.Unsafe` 分配在堆外。

!!! note "final val"
    `tungstenMemoryMode` 是 `final val` 值，因此只在[创建](#creating-instance) `MemoryManager` 时初始化一次。

满足以下所有条件时，`tungstenMemoryMode` 为 `OFF_HEAP`：

* 启用了配置属性 [spark.memory.offHeap.enabled](../configuration-properties.md#spark.memory.offHeap.enabled)

* 配置属性 [spark.memory.offHeap.size](../configuration-properties.md#spark.memory.offHeap.size) 大于 `0`

* JVM 支持非对齐内存访问，又称 **unaligned Unsafe**，即 `sun.misc.Unsafe` 包可用，且底层系统具备非对齐访问能力

否则，`tungstenMemoryMode` 为 `ON_HEAP`。

!!! note
    由于配置属性 [spark.memory.offHeap.enabled](../configuration-properties.md#spark.memory.offHeap.enabled) 默认关闭，配置属性 [spark.memory.offHeap.size](../configuration-properties.md#spark.memory.offHeap.size) 默认为 `0`，Apache Spark 似乎鼓励使用分配在 JVM 堆上的 Tungsten 内存，即 `ON_HEAP`。

以下情况会使用 `tungstenMemoryMode`：

* [创建](#creating-instance) `MemoryManager` 并初始化内部属性 [pageSizeBytes](#pageSizeBytes) 和 [tungstenMemoryAllocator](#tungstenMemoryAllocator) 时
* [创建](TaskMemoryManager.md#tungstenMemoryMode) `TaskMemoryManager` 时

## <span id="tungstenMemoryAllocator"> MemoryAllocator { #memoryallocator }

```scala
tungstenMemoryAllocator: MemoryAllocator
```

`MemoryManager` 根据 [MemoryMode](#tungstenMemoryMode) 选择要使用的 [MemoryAllocator](MemoryAllocator.md)。

!!! note "final val"
    `tungstenMemoryAllocator` 是 `final val` 值，因此只在[创建](#creating-instance) `MemoryManager` 时初始化一次。

MemoryMode  | MemoryAllocator
------------|----------------
 `ON_HEAP`  | [HeapMemoryAllocator](MemoryAllocator.md#HEAP)
 `OFF_HEAP` | [UnsafeMemoryAllocator](MemoryAllocator.md#UNSAFE)

以下情况会使用 `tungstenMemoryAllocator`：

* 请求 `TaskMemoryManager` [分配内存页](TaskMemoryManager.md#allocatePage)、[释放内存页](TaskMemoryManager.md#freePage)以及[清理所有已分配的内存](TaskMemoryManager.md#cleanUpAllAllocatedMemory)时

## 页大小 { #pageSizeBytes }

如果定义了 [spark.buffer.pageSize](../configuration-properties.md#spark.buffer.pageSize)，`pageSizeBytes` 就取它的值，否则取[默认页大小](#defaultPageSizeBytes)。

以下情况会使用 `pageSizeBytes`：

* 从 `TaskMemoryManager` 获取[页大小](TaskMemoryManager.md#pageSizeBytes)时

### 默认页大小 { #defaultPageSizeBytes }

```scala
defaultPageSizeBytes: Long
```

??? note "惰性值"
    `defaultPageSizeBytes` 是 Scala 的 **惰性值**，可以保证初始化代码只在首次访问时执行一次，计算出的值之后不再改变。

    详见 [Scala Language Specification]({{ scala.spec }}/05-classes-and-objects.html#lazy)。

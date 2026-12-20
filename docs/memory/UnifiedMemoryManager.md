# UnifiedMemoryManager { #unifiedmemorymanager }

`UnifiedMemoryManager` 是一种 [MemoryManager](MemoryManager.md)，其 [onHeapExecutionMemory](MemoryManager.md#onHeapExecutionMemory) 等于[最大堆内存](#maxHeapMemory)减去 [onHeapStorageRegionSize](#onHeapStorageRegionSize)。

`UnifiedMemoryManager` 在存储内存和执行内存之间采用软边界，允许一个区域向另一个区域借用内存，以满足自身的内存请求。

## 创建实例 { #creating-instance }

创建 `UnifiedMemoryManager` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* [最大堆内存](#maxHeapMemory)
* [堆内存储区域的大小](#onHeapStorageRegionSize)
* <span id="numCores"> CPU 核数

创建过程中，`UnifiedMemoryManager` 会[通过断言检查不变量是否成立](#assertInvariants)。

`UnifiedMemoryManager` 通过工厂方法 [apply](#apply) 创建。

### <span id="assertInvariants"> 不变量 { #invariants }

`UnifiedMemoryManager` 断言以下条件成立：

* [堆内 ExecutionMemoryPool](MemoryManager.md#onHeapExecutionMemoryPool) 与[堆内 StorageMemoryPool](MemoryManager.md#onHeapStorageMemoryPool) 的池大小之和正好等于[最大堆内存](#maxHeapMemory)

* [堆外 ExecutionMemoryPool](MemoryManager.md#offHeapExecutionMemoryPool) 与[堆外 StorageMemoryPool](MemoryManager.md#offHeapStorageMemoryPool) 的池大小之和正好等于[最大堆外内存](MemoryManager.md#maxOffHeapMemory)

## <span id="maxOnHeapStorageMemory"> 可用堆内存储内存总量 { #total-available-on-heap-memory-for-storage }

```scala
maxOnHeapStorageMemory: Long
```

`maxOnHeapStorageMemory` 是 [MemoryManager](MemoryManager.md#maxOnHeapStorageMemory) 抽象的一部分。

`maxOnHeapStorageMemory` 等于[最大堆内存](#maxHeapMemory)减去[堆内执行内存池](MemoryManager.md#onHeapExecutionMemoryPool)的[已用内存](ExecutionMemoryPool.md#memoryUsed)。

## <span id="onHeapStorageRegionSize"> 堆内存储内存的大小 { #size-of-the-on-heap-storage-memory }

[创建](#creating-instance) `UnifiedMemoryManager` 时会传入堆内存储区域的大小。

该大小等于[最大堆内存](#getMaxMemory)乘以配置属性 [spark.memory.storageFraction](../configuration-properties.md#spark.memory.storageFraction) 指定的比例。

[最大堆内存](#maxHeapMemory)中余下的内存空间用作[堆内执行内存](MemoryManager.md#onHeapExecutionMemory)。

## <span id="apply"> 创建 UnifiedMemoryManager { #creating-unifiedmemorymanager }

```scala
apply(
  conf: SparkConf,
  numCores: Int): UnifiedMemoryManager
```

`apply` 用[最大堆内存](#maxHeapMemory)创建一个 [UnifiedMemoryManager](#creating-instance)，并把[堆内存储区域的大小](#onHeapStorageRegionSize)设为[最大内存](#getMaxMemory)乘以 [spark.memory.storageFraction](../configuration-properties.md#spark.memory.storageFraction)。

以下情况会使用 `apply`：

* 使用 `SparkEnv` 工具为 driver 和 executor [创建基础 SparkEnv](../SparkEnv.md#create) 时

## <span id="getMaxMemory"><span id="maxHeapMemory"> 最大堆内存 { #maximum-heap-memory }

[创建](#creating-instance) `UnifiedMemoryManager` 时，会传入可用于执行和存储的最大堆内存。创建时使用工厂方法 [apply](#apply)，该方法会调用 `getMaxMemory`。

`UnifiedMemoryManager` 确保 driver 的系统内存至少是[预留系统内存](#RESERVED_SYSTEM_MEMORY_BYTES)的 `1.5` 倍。否则，`getMaxMemory` 会抛出 `IllegalArgumentException`：

```text
System memory [systemMemory] must be at least [minSystemMemory].
Please increase heap size using the --driver-memory option or spark.driver.memory in Spark configuration.
```

`UnifiedMemoryManager` 确保 executor 内存，即 [spark.executor.memory](../configuration-properties.md#spark.executor.memory)，不小于[预留系统内存](#RESERVED_SYSTEM_MEMORY_BYTES)。否则，`getMaxMemory` 会抛出 `IllegalArgumentException`：

```text
Executor memory [executorMemory] must be at least [minSystemMemory].
Please increase executor memory using the --executor-memory option or spark.executor.memory in Spark configuration.
```

`UnifiedMemoryManager` 把系统内存减去[预留内存](#RESERVED_SYSTEM_MEMORY_BYTES)后的部分视为“可用”内存。

`UnifiedMemoryManager` 按配置属性 [spark.memory.fraction](../configuration-properties.md#spark.memory.fraction) 取“可用”内存的一部分作为最大堆内存。

### 演示 { #demo }

```text
// local mode with --conf spark.driver.memory=2g
scala> sc.getConf.getSizeAsBytes("spark.driver.memory")
res0: Long = 2147483648

scala> val systemMemory = Runtime.getRuntime.maxMemory

// fixed amount of memory for non-storage, non-execution purposes
// UnifiedMemoryManager.RESERVED_SYSTEM_MEMORY_BYTES
val reservedMemory = 300 * 1024 * 1024

// minimum system memory required
val minSystemMemory = (reservedMemory * 1.5).ceil.toLong

val usableMemory = systemMemory - reservedMemory

val memoryFraction = sc.getConf.getDouble("spark.memory.fraction", 0.6)
scala> val maxMemory = (usableMemory * memoryFraction).toLong
maxMemory: Long = 956615884

import org.apache.spark.network.util.JavaUtils
scala> JavaUtils.byteStringAsMb(maxMemory + "b")
res1: Long = 912
```

## <span id="RESERVED_SYSTEM_MEMORY_BYTES"> 预留系统内存 { #reserved-system-memory }

[计算最大堆内存](#getMaxMemory)时，`UnifiedMemoryManager` 把 `300MB`，即 `300 * 1024 * 1024` 字节，作为预留系统内存。

## <span id="acquireExecutionMemory"> 为任务获取执行内存 { #acquiring-execution-memory-for-task }

```scala
acquireExecutionMemory(
  numBytes: Long,
  taskAttemptId: Long,
  memoryMode: MemoryMode): Long
```

`acquireExecutionMemory` [通过断言检查不变量是否成立](#assertInvariants)。

`acquireExecutionMemory` 根据给定的 `MemoryMode` 选择执行内存池、存储内存池、存储区域大小和最大内存。

MemoryMode | ON_HEAP | OFF_HEAP
-----------|---------|---------
executionPool | [onHeapExecutionMemoryPool](MemoryManager.md#onHeapExecutionMemoryPool) | [offHeapExecutionMemoryPool](MemoryManager.md#offHeapExecutionMemoryPool)
storagePool   | [onHeapStorageMemoryPool](MemoryManager.md#onHeapStorageMemoryPool) | [offHeapStorageMemoryPool](MemoryManager.md#offHeapStorageMemoryPool)
storageRegionSize | [onHeapStorageRegionSize](#onHeapStorageRegionSize) | [offHeapStorageMemory](MemoryManager.md#offHeapStorageMemory)
maxMemory     | [maxHeapMemory](#maxHeapMemory) | [maxOffHeapMemory](MemoryManager.md#maxOffHeapMemory)

最后，`acquireExecutionMemory` 传入 [maybeGrowExecutionPool](#maybeGrowExecutionPool) 函数和[用于计算执行内存池最大容量的函数](#computeMaxExecutionPoolSize)，请求 [ExecutionMemoryPool](ExecutionMemoryPool.md) [获取](ExecutionMemoryPool.md#acquireMemory) `numBytes` 字节的内存。

---

`acquireExecutionMemory` 是 [MemoryManager](MemoryManager.md#acquireExecutionMemory) 抽象的一部分。

### <span id="maybeGrowExecutionPool"> maybeGrowExecutionPool { #maybegrowexecutionpool }

```scala
maybeGrowExecutionPool(
  extraMemoryNeeded: Long): Unit
```

`maybeGrowExecutionPool`……FIXME

### <span id="computeMaxExecutionPoolSize"> 执行内存池的最大容量 { #maximum-size-of-execution-pool }

```scala
computeMaxExecutionPoolSize(): Long
```

`computeMaxExecutionPoolSize` 根据当前内存模式（`ON_HEAP` 或 `OFF_HEAP`），取以下两个值中的较小值：

* [堆内](MemoryManager.md#onHeapStorageMemoryPool)或[堆外](MemoryManager.md#offHeapStorageMemoryPool)存储内存池的[已用内存](StorageMemoryPool.md#memoryUsed)
* [堆内](#onHeapStorageRegionSize)或[堆外](MemoryManager.md#offHeapStorageMemory)存储内存大小

最后，`computeMaxExecutionPoolSize` 返回最大内存减去上述较小值后的剩余内存量。对于 `ON_HEAP` 和 `OFF_HEAP` 内存模式，最大内存分别是 [maxHeapMemory](#maxHeapMemory) 和 [maxOffHeapMemory](MemoryManager.md#maxOffHeapMemory)。

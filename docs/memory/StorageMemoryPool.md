# StorageMemoryPool { #storagememorypool }

`StorageMemoryPool` 是一种 [MemoryPool](MemoryPool.md)。

## 创建实例 { #creating-instance }

创建 `StorageMemoryPool` 需要以下参数：

* <span id="lock"> 锁对象
* <span id="memoryMode"> `MemoryMode`（`ON_HEAP` 或 `OFF_HEAP`）

以下情况会创建 `StorageMemoryPool`：

* 创建 `MemoryManager` 并初始化[堆内](MemoryManager.md#onHeapStorageMemoryPool)和[堆外](MemoryManager.md#offHeapStorageMemoryPool)存储内存池时

## <span id="_memoryStore"><span id="memoryStore"><span id="setMemoryStore"> MemoryStore { #memorystore }

请求 `MemoryManager` [将 MemoryStore 与堆内和堆外存储内存池关联](MemoryManager.md#setMemoryStore)时，它会将该 [MemoryStore](../storage/MemoryStore.md) 传给 `StorageMemoryPool`。

在执行以下操作时，`StorageMemoryPool` 会使用该 `MemoryStore` [驱逐数据块](../storage/MemoryStore.md#evictBlocksToFreeSpace)：

* [获取内存](#acquireMemory)
* [释放空间以缩小内存池](#freeSpaceToShrinkPool)

## <span id="memoryUsed"><span id="_memoryUsed"> 已用内存大小 { #size-of-memory-used }

`StorageMemoryPool` 跟踪已[获取](#acquireMemory)的内存大小。

调用 `StorageMemoryPool` 的 [releaseMemory](#releaseMemory) 或 [releaseAllMemory](#releaseAllMemory) 时，已用内存量会减少。

`memoryUsed` 是 [MemoryPool](MemoryPool.md#memoryUsed) 抽象的一部分。

## <span id="acquireMemory"> 获取内存 { #acquiring-memory }

```scala
acquireMemory(
  blockId: BlockId,
  numBytes: Long): Boolean
acquireMemory(
  blockId: BlockId,
  numBytesToAcquire: Long,
  numBytesToFree: Long): Boolean
```

`acquireMemory`……FIXME

以下情况会使用 `acquireMemory`：

* 请求 `UnifiedMemoryManager` [获取存储内存](UnifiedMemoryManager.md#acquireStorageMemory)时

## <span id="freeSpaceToShrinkPool"> 释放空间以缩小内存池 { #freeing-space-to-shrink-pool }

```scala
freeSpaceToShrinkPool(
  spaceToFree: Long): Long
```

`freeSpaceToShrinkPool`……FIXME

以下情况会使用 `freeSpaceToShrinkPool`：

* 请求 `UnifiedMemoryManager` [获取执行内存](UnifiedMemoryManager.md#acquireExecutionMemory)时

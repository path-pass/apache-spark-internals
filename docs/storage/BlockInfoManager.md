# BlockInfoManager { #blockinfomanager }

[BlockManager](BlockManager.md) 和 [MemoryStore](MemoryStore.md#blockInfoManager) 使用 `BlockInfoManager` 管理[内存数据块的元数据](#infos)，并通过[读](#lockForReading)[锁](#locks)和[写](#lockForWriting)锁控制并发访问。

创建 [MemoryStore](MemoryStore.md#blockInfoManager) 和 `BlockManagerManagedBuffer` 时会使用 `BlockInfoManager`。

## 创建实例 { #creating-instance }

创建 `BlockInfoManager` 不需要任何参数。

`BlockInfoManager` 是为 [BlockManager](BlockManager.md#blockInfoManager) 创建的

![BlockInfoManager 与 BlockManager](../images/storage/BlockInfoManager-BlockManager.png)

## <span id="infos"> 数据块元数据 { #block-metadata }

```scala
infos: HashMap[BlockId, BlockInfo]
```

`BlockInfoManager` 使用一个注册表，按[数据块](BlockId.md)记录[数据块元数据](BlockInfo.md)。

## 锁 { #locks }

**锁** 是一种机制，用于控制对数据的并发访问，防止使用同一资源的操作相互干扰而造成破坏。

`BlockInfoManager` 以任务尝试为单位管理[读](#readLocksByTask)锁和[写](#writeLocksByTask)锁。

### <span id="readLocksByTask"> 读锁 { #read-locks }

```scala
readLocksByTask: HashMap[TaskAttemptId, ConcurrentHashMultiset[BlockId]]
```

`BlockInfoManager` 使用注册表 `readLocksByTask`，按 `TaskAttemptId` 跟踪各任务以及它们加了读锁的数据块（以 [BlockId](BlockId.md) 表示）。

请求 `BlockInfoManager` [注册任务尝试](#registerTask)时，会添加新条目。

在 [lockForReading](#lockForReading) 中，会为已有的任务尝试添加新的 `BlockId`。

### <span id="writeLocksByTask"> 写锁 { #write-locks }

按 `TaskAttemptId` 跟踪各任务以及它们加了写锁的数据块（以 [BlockId](BlockId.md) 表示）。

## <span id="registerTask"> 注册任务（执行尝试） { #registering-task-execution-attempt }

```scala
registerTask(
  taskAttemptId: Long): Unit
```

`registerTask` 按任务尝试 ID，在内部注册表 [readLocksByTask](#readLocksByTask) 中为给定任务注册一个新的“空”条目。

以下情况会使用 `registerTask`：

* [创建](#creating-instance) `BlockInfoManager` 时
* 调用 `BlockManager` 的 [registerTask](BlockManager.md#registerTask) 时

## <span id="downgradeLock"> 把排他写锁降级为共享读锁 { #downgrading-exclusive-write-lock-to-shared-read-lock }

```scala
downgradeLock(
  blockId: BlockId): Unit
```

`downgradeLock` 会记录如下 TRACE 日志：

```text
Task [currentTaskAttemptId] downgrading write lock for [blockId]
```

`downgradeLock`……FIXME

以下情况会使用 `downgradeLock`：

* 调用 `BlockManager` 的 [doPut](BlockManager.md#doPut) 和 [downgradeLock](BlockManager.md#downgradeLock) 时

## <span id="lockForReading"> 获取数据块的读锁 { #obtaining-read-lock-for-block }

```scala
lockForReading(
  blockId: BlockId,
  blocking: Boolean = true): Option[BlockInfo]
```

如果给定的内存数据块已经注册，且没有写者任务在使用它，`lockForReading` 就为它加读锁。

执行时，`lockForReading` 会记录如下 TRACE 日志：

```text
Task [currentTaskAttemptId] trying to acquire read lock for [blockId]
```

`lockForReading` 在注册表 [infos](#infos) 中查找数据块 `blockId` 的元数据。

如果找不到元数据，`lockForReading` 返回 `None`，这表示该数据块不存在或已被移除，任何线程都可以获取写锁。

如果找到了元数据（即该数据块已注册），`lockForReading` 会检查所谓的 _writerTask_。只有在[数据块没有写者任务](BlockInfo.md#NO_WRITER)时，才能获取读锁。此时，数据块元数据的 `readerCount` 加一，该数据块被记录到内部注册表 [readLocksByTask](#readLocksByTask) 中。`lockForReading` 会记录如下 TRACE 日志：

```text
Task [currentTaskAttemptId] acquired read lock for [blockId]
```

返回数据块 `blockId` 的 `BlockInfo`。

!!! note
    `-1024` 是一个特殊的 `taskAttemptId`（[NON_TASK_WRITER](BlockInfo.md#NON_TASK_WRITER)），用于标记非任务线程，例如 driver 线程或执行单元测试代码的线程。

对于 `writerTask` 不是 [NO_WRITER](BlockInfo.md#NO_WRITER) 的数据块，如果启用了 `blocking`，`lockForReading` 会一直等待，直到另一个线程调用该对象的 `Object.notify` 或 `Object.notifyAll` 方法。

启用 `blocking` 时，它会反复执行等待读锁的流程，直到返回 `None` 或获取到锁为止。

如果禁用了 `blocking` 且无法获取锁，会立即返回 `None`。

!!! note
    `lockForReading` 是 `synchronized` 方法，即不能有两个对象同时使用该方法及其他实例方法。

以下情况会使用 `lockForReading`：

* 调用 `BlockInfoManager` 的 [downgradeLock](#downgradeLock) 和 [lockNewBlockForWriting](#lockNewBlockForWriting) 时
* 调用 `BlockManager` 的 [getLocalValues](BlockManager.md#getLocalValues)、[getLocalBytes](BlockManager.md#getLocalBytes) 和 [replicateBlock](BlockManager.md#replicateBlock) 时
* 调用 `BlockManagerManagedBuffer` 的 `retain` 时

## <span id="lockForWriting"> 获取数据块的写锁 { #obtaining-write-lock-for-block }

```scala
lockForWriting(
  blockId: BlockId,
  blocking: Boolean = true): Option[BlockInfo]
```

`lockForWriting` 会记录如下 TRACE 日志：

```text
Task [currentTaskAttemptId] trying to acquire write lock for [blockId]
```

`lockForWriting` 在注册表 [infos](#infos) 中查找 `blockId`。如果找不到 [BlockInfo](BlockInfo.md)，就返回 `None`。否则，会[检查数据块 `blockId` 的 `writerTask` 是否为 `BlockInfo.NO_WRITER`](BlockInfo.md#NO_WRITER)，以及该数据块是否没有读者（即 `readerCount` 为 `0`）；只有满足这些条件时才返回锁。

如果可以返回写锁，`lockForWriting` 会将 `BlockInfo.writerTask` 设为 `currentTaskAttemptId`，并在内部注册表 [writeLocksByTask](#writeLocksByTask) 中添加一条新的映射。`lockForWriting` 会记录如下 TRACE 日志：

```text
Task [currentTaskAttemptId] acquired write lock for [blockId]
```

如果出于某种原因 [`blockId` 有写者](BlockInfo.md#writerTask)，或者读者数量为正，即 `BlockInfo.readerCount` 大于 `0`，如果启用了传入的 `blocking` 标志，该方法会等待并反复尝试获取写锁，直到成功。

NOTE:（可能死锁）该方法是 `synchronized` 的，并且可能阻塞，即调用 `wait`，使当前线程一直等待，直到另一个线程调用该对象的 `Object.notify` 或 `Object.notifyAll` 方法。

如果内部注册表 [infos](#infos) 中没有 `blockId`，或者禁用了 `blocking` 标志且无法获取写锁，`lockForWriting` 返回 `None`。

以下情况会使用 `lockForWriting`：

* 调用 `BlockInfoManager` 的 [lockNewBlockForWriting](#lockNewBlockForWriting) 时
* 调用 `BlockManager` 的 [removeBlock](BlockManager.md#removeBlock) 时
* 调用 `MemoryStore` 的 [evictBlocksToFreeSpace](MemoryStore.md#evictBlocksToFreeSpace) 时

## <span id="lockNewBlockForWriting"> 获取新数据块的写锁 { #obtaining-write-lock-for-new-block }

```scala
lockNewBlockForWriting(
  blockId: BlockId,
  newBlockInfo: BlockInfo): Boolean
```

仅当成功注册该数据块时，`lockNewBlockForWriting` 才会为 `blockId` 获取写锁。

!!! note
    `lockNewBlockForWriting` 与 [lockForWriting](#lockForWriting) 方法类似，但面向全新的数据块。

执行时，`lockNewBlockForWriting` 会记录如下 TRACE 日志：

```text
Task [currentTaskAttemptId] trying to put [blockId]
```

如果[其他线程已经创建了该数据块](#lockForReading)，`lockNewBlockForWriting` 返回 `false` 并结束。如果该数据块不存在，会把 `newBlockInfo` 记录到内部注册表 [infos](#infos) 中，并[为当前客户端给该数据块加写锁](#lockForWriting)。然后，`lockNewBlockForWriting` 返回 `true`。

!!! note
    `lockNewBlockForWriting` 在 `synchronized` 块中执行，因此一旦锁定 `BlockInfoManager`，其他内部注册表应该只有当前线程可以访问。

以下情况会使用 `lockNewBlockForWriting`：

* 调用 `BlockManager` 的 [doPut](BlockManager.md#doPut) 时

## <span id="unlock"> 释放数据块上的锁 { #releasing-lock-on-block }

```scala
unlock(
  blockId: BlockId,
  taskAttemptId: Option[TaskAttemptId] = None): Unit
```

`unlock` 会记录如下 TRACE 日志：

```text
Task [currentTaskAttemptId] releasing lock for [blockId]
```

`unlock` 获取 `blockId` 的元数据；如果找不到该数据块，会抛出 `IllegalStateException`。

如果该数据块的[写者任务](BlockInfo.md#writerTask)不是 [NO_WRITER](BlockInfo.md#NO_WRITER)，就把它设为 NO_WRITER，并从内部注册表 [writeLocksByTask](#writeLocksByTask) 中移除[当前任务尝试](#currentTaskAttemptId)的数据块 `blockId`。

否则，如果写者任务确实是 `NO_WRITER`，就认为该数据块[加了读锁](BlockInfo.md#readerCount)。数据块 `blockId` 的计数器 `readerCount` 减一，并从内部注册表 [readLocksByTask](#readLocksByTask) 中移除该任务尝试对该数据块持有的读锁。

最后，`unlock` 唤醒所有在等待 `BlockInfoManager` 的线程。

以下情况会使用 `unlock`：

* 调用 `BlockInfoManager` 的 [downgradeLock](#downgradeLock) 时
* 调用 `BlockManager` 的 [releaseLock](BlockManager.md#releaseLock) 和 [doPut](BlockManager.md#doPut) 时
* 调用 `BlockManagerManagedBuffer` 的 `release` 时
* 调用 `MemoryStore` 的 [evictBlocksToFreeSpace](MemoryStore.md#evictBlocksToFreeSpace) 时

## 日志 { #logging }

为 `org.apache.spark.storage.BlockInfoManager` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.storage.BlockInfoManager=ALL
```

参见[日志](../spark-logging.md)。

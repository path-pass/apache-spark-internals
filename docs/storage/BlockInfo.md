# BlockInfo { #blockinfo }

`BlockInfo` 是存储在 [MemoryStore](MemoryStore.md) 或 [DiskStore](DiskStore.md) 中的[数据块](BlockId.md)的元数据。

## 创建实例 { #creating-instance }

创建 `BlockInfo` 需要以下参数：

* <span id="level"> [StorageLevel](StorageLevel.md)
* <span id="classTag"> `ClassTag` ([Scala]({{ scala.api }}/scala/reflect/ClassTag.html))
* <span id="tellMaster"> `tellMaster` 标志

以下情况会创建 `BlockInfo`：

* 调用 `BlockManager` 的 [doPut](BlockManager.md#doPut) 时

## <span id="size"><span id="_size"> 数据块大小 { #block-size }

`BlockInfo` 记录数据块的大小，单位为字节。

该大小默认为 `0`，在以下情况下会改变：

* 调用 `BlockStoreUpdater` 的 [save](BlockStoreUpdater.md#save) 时
* 调用 `BlockManager` 的 [doPutIterator](BlockManager.md#doPutIterator) 时

## <span id="readerCount"> 读者计数 { #reader-count }

`readerCount` 表示该数据块当前持有的读锁数量

`readerCount` 默认为 `0`。

以下情况下 `readerCount` 会重置为 `0`：

* 请求 `BlockInfoManager` [移除数据块](BlockInfoManager.md#removeBlock)以及调用其 [clear](BlockInfoManager.md#clear) 时

[获取读锁](BlockInfoManager.md#lockForReading)时 `readerCount` 加一，在以下情况下减少：

* 请求 `BlockInfoManager` [释放锁](BlockInfoManager.md#unlock)和调用其 [releaseAllLocksForTask](BlockInfoManager.md#releaseAllLocksForTask) 时

## <span id="writerTask"><span id="NO_WRITER"> 写者任务 { #writer-task }

属性 `writerTask` 是持有[该数据块写锁](BlockInfoManager.md#lockForWriting)的任务 ID，或者是以下值之一：

* <span id="NO_WRITER"> `-1`：没有写者，因此没有线程持有写锁
* <span id="NON_TASK_WRITER"> `-1024`：由非任务线程持有写锁，例如由 driver 线程或单元测试代码获取写锁

以下情况下会将任务 ID 赋给 `writerTask`：

* 调用 `BlockInfoManager` 的 [lockForWriting](BlockInfoManager.md#lockForWriting)、[unlock](#unlock)、[releaseAllLocksForTask](#releaseAllLocksForTask)、[removeBlock](#removeBlock)、[clear](#clear) 时

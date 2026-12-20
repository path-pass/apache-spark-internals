# ByteBufferBlockStoreUpdater { #bytebufferblockstoreupdater }

`ByteBufferBlockStoreUpdater` 是一种 [BlockStoreUpdater](BlockStoreUpdater.md)，[BlockManager](BlockManager.md) 用它将[内存](#bytes)中已有的字节序列存储为数据块。

## 创建实例 { #creating-instance }

创建 `ByteBufferBlockStoreUpdater` 需要以下参数：

* <span id="blockId"> [BlockId](BlockId.md)
* <span id="level"> [StorageLevel](StorageLevel.md)
* <span id="classTag"> `ClassTag` ([Scala]({{ scala.api }}/scala/reflect/ClassTag.html))
* <span id="bytes"> `ChunkedByteBuffer`
* <span id="tellMaster"> `tellMaster` 标志（默认值：`true`）
* <span id="keepReadLock"> `keepReadLock` 标志（默认值：`false`）

以下情况会创建 `ByteBufferBlockStoreUpdater`：

* 请求 `BlockManager` [在本地存储数据块（字节）](BlockManager.md#putBytes)时

## <span id="blockData"> 数据块内容 { #block-data }

```scala
blockData(): BlockData
```

`blockData` 用 [ChunkedByteBuffer](#bytes) 创建一个 `ByteBufferBlockData`。

`blockData` 是 [BlockStoreUpdater](BlockStoreUpdater.md#blockData) 抽象的一部分。

## <span id="readToByteBuffer"> readToByteBuffer { #readtobytebuffer }

```scala
readToByteBuffer(): ChunkedByteBuffer
```

`readToByteBuffer` 直接返回创建时传入的 [ChunkedByteBuffer](#bytes)。

`readToByteBuffer` 是 [BlockStoreUpdater](BlockStoreUpdater.md#readToByteBuffer) 抽象的一部分。

## <span id="saveToDiskStore"> 把数据块存储到磁盘 { #storing-block-to-disk }

```scala
saveToDiskStore(): Unit
```

`saveToDiskStore` 以 [BlockId](#blockId) 和 [ChunkedByteBuffer](#bytes) 为参数，调用 [DiskStore](BlockManager.md#diskStore)（属于父 [BlockManager](BlockManager.md)）的 [putBytes](DiskStore.md#putBytes)。

`saveToDiskStore` 是 [BlockStoreUpdater](BlockStoreUpdater.md#saveToDiskStore) 抽象的一部分。

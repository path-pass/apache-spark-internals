# TempFileBasedBlockStoreUpdater { #tempfilebasedblockstoreupdater }

`TempFileBasedBlockStoreUpdater` 是一种 [BlockStoreUpdater](BlockStoreUpdater.md)，[BlockManager](BlockManager.md) 用它将[本地临时文件](#tmpFile)中的字节序列存储为数据块。

## 创建实例 { #creating-instance }

创建 `TempFileBasedBlockStoreUpdater` 需要以下参数：

* <span id="blockId"> [BlockId](BlockId.md)
* <span id="level"> [StorageLevel](StorageLevel.md)
* <span id="classTag"> `ClassTag` ([Scala]({{ scala.api }}/scala/reflect/ClassTag.html))
* <span id="tmpFile"> 临时文件
* <span id="blockSize"> 数据块大小
* <span id="tellMaster"> `tellMaster` 标志（默认值：`true`）
* <span id="keepReadLock"> `keepReadLock` 标志（默认值：`false`）

以下情况会创建 `TempFileBasedBlockStoreUpdater`：

* 调用 `BlockManager` 的 [putBlockDataAsStream](BlockManager.md#putBlockDataAsStream) 时
* 调用 `PythonBroadcast` 的 `readObject` 时

## <span id="blockData"> 数据块内容 { #block-data }

```scala
blockData(): BlockData
```

`blockData` 以[临时文件](#tmpFile)和[数据块大小](#blockSize)为参数，调用 [DiskStore](BlockManager.md#diskStore)（属于父 [BlockManager](BlockManager.md)）的 [getBytes](DiskStore.md#getBytes)。

`blockData` 是 [BlockStoreUpdater](BlockStoreUpdater.md#blockData) 抽象的一部分。

## <span id="saveToDiskStore"> 把数据块存储到磁盘 { #storing-block-to-disk }

```scala
saveToDiskStore(): Unit
```

`saveToDiskStore` 调用 [DiskStore](BlockManager.md#diskStore)（属于父 [BlockManager](BlockManager.md)）的 [moveFileToBlock](DiskStore.md#moveFileToBlock)。

`saveToDiskStore` 是 [BlockStoreUpdater](BlockStoreUpdater.md#saveToDiskStore) 抽象的一部分。

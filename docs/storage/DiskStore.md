# DiskStore { #diskstore }

`DiskStore` 为 [BlockManager](BlockManager.md#diskStore) 管理磁盘上的数据块。

![DiskStore 与 BlockManager](../images/storage/DiskStore-BlockManager.png)

## 创建实例 { #creating-instance }

创建 `DiskStore` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="diskManager"> [DiskBlockManager](DiskBlockManager.md)
* <span id="securityManager"> `SecurityManager`

`DiskStore` 是为 [BlockManager](BlockManager.md#diskStore) 创建的。

## <span id="blockSizes"> 数据块大小 { #block-sizes }

```scala
blockSizes: ConcurrentHashMap[BlockId, Long]
```

`DiskStore` 使用 `ConcurrentHashMap`（[Java]({{ java.api }}/java/util/concurrent/ConcurrentHashMap.html)）作为注册表，记录各[数据块](BlockId.md)及其在磁盘上的数据大小。

执行 [put](#put) 和 [moveFileToBlock](#moveFileToBlock) 时会添加新条目。

执行 [remove](#remove) 时会移除条目。

## <span id="putBytes"> putBytes { #putbytes }

```scala
putBytes(
  blockId: BlockId,
  bytes: ChunkedByteBuffer): Unit
```

`putBytes` 执行 [put](#put) 存入数据块，并将缓冲区中的数据写入给定的通道。

以下情况会使用 `putBytes`：

* 调用 `ByteBufferBlockStoreUpdater` 的 [saveToDiskStore](ByteBufferBlockStoreUpdater.md#saveToDiskStore) 时
* 调用 `BlockManager` 的 [dropFromMemory](BlockManager.md#dropFromMemory) 时

## <span id="getBytes"> getBytes { #getbytes }

```scala
getBytes(
  blockId: BlockId): BlockData
getBytes(
  f: File,
  blockSize: Long): BlockData
```

`getBytes` 从 [DiskBlockManager](#diskManager) 获取[数据块文件](DiskBlockManager.md#getFile)和[大小](#getSize)。

`getBytes` 调用 [SecurityManager](#securityManager) 的 `getIOEncryptionKey`，如果有加密密钥就返回 `EncryptedBlockData`，否则返回 `DiskBlockData`。

以下情况会使用 `getBytes`：

* 调用 `TempFileBasedBlockStoreUpdater` 的 [blockData](TempFileBasedBlockStoreUpdater.md#blockData) 时
* 调用 `BlockManager` 的 [getLocalValues](BlockManager.md#getLocalValues)、[doGetLocalBytes](BlockManager.md#doGetLocalBytes) 时

## <span id="getSize"> getSize { #getsize }

```scala
getSize(
  blockId: BlockId): Long
```

`getSize` 在注册表 [blockSizes](#blockSizes) 中查找该数据块。

以下情况会使用 `getSize`：

* 调用 `BlockManager` 的 [getStatus](BlockManager.md#getStatus)、[getCurrentBlockStatus](BlockManager.md#getCurrentBlockStatus)、[doPutIterator](BlockManager.md#doPutIterator) 时
* 从 `DiskStore` 获取[数据块字节](#getBytes)时

## <span id="moveFileToBlock"> moveFileToBlock { #movefiletoblock }

```scala
moveFileToBlock(
  sourceFile: File,
  blockSize: Long,
  targetBlockId: BlockId): Unit
```

`moveFileToBlock`……FIXME

以下情况会使用 `moveFileToBlock`：

* 调用 `TempFileBasedBlockStoreUpdater` 的 [saveToDiskStore](TempFileBasedBlockStoreUpdater.md#saveToDiskStore) 时

## <span id="contains"> 检查数据块文件是否存在 { #checking-if-block-file-exists }

```scala
contains(
  blockId: BlockId): Boolean
```

`contains` 从 [DiskBlockManager](#diskManager) 获取[数据块文件](DiskBlockManager.md#getFile)，并检查该文件是否真的存在。

以下情况会使用 `contains`：

* 调用 `BlockManager` 的 [getStatus](BlockManager.md#getStatus)、[getCurrentBlockStatus](BlockManager.md#getCurrentBlockStatus)、[getLocalValues](BlockManager.md#getLocalValues)、[doGetLocalBytes](BlockManager.md#doGetLocalBytes)、[dropFromMemory](BlockManager.md#dropFromMemory) 时
* 调用 `DiskStore` 的 [put](#put) 时

## <span id="put"> 把数据块持久化到磁盘 { #persisting-block-to-disk }

```scala
put(
  blockId: BlockId)(
  writeFunc: WritableByteChannel => Unit): Unit
```

`put` 会记录如下 DEBUG 日志：

```text
Attempting to put block [blockId]
```

`put` 从 [DiskBlockManager](#diskManager) 获取输入 [BlockId](BlockId.md) 对应的[数据块文件](DiskBlockManager.md#getFile)。

`put` [以写模式打开数据块文件](#openForWrite)，并将文件的写入通道包装成 `CountingWritableChannel`，以统计写入的字节数。`put` 以数据块文件的 `WritableByteChannel` 为参数执行给定的 `writeFunc` 函数，并把写入的字节数保存到注册表 [blockSizes](#blockSizes) 中。

最后，`put` 会记录如下 DEBUG 日志：

```text
Block [fileName] stored as [size] file on disk in [time] ms
```

如果出现任何异常，`put` 会[删除数据块文件](#remove)。

如果[数据块已经存储](#contains)，`put` 会抛出 `IllegalStateException`：

```text
Block [blockId] is already present in the disk store
```

以下情况会使用 `put`：

* 调用 `BlockManager` 的 [doPutIterator](BlockManager.md#doPutIterator) 和 [dropFromMemory](BlockManager.md#dropFromMemory) 时
* 调用 `DiskStore` 的 [putBytes](#putBytes) 时

## <span id="remove"> 移除数据块 { #removing-block }

```scala
remove(
  blockId: BlockId): Boolean
```

`remove`……FIXME

以下情况会使用 `remove`：

* 调用 `BlockManager` 的 [removeBlockInternal](BlockManager.md#removeBlockInternal) 时
* 调用 `DiskStore` 的 [put](#put) 且抛出 `IOException` 时

## 日志 { #logging }

为 `org.apache.spark.storage.DiskStore` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.storage.DiskStore=ALL
```

参见[日志](../spark-logging.md)。

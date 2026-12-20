# IndexShuffleBlockResolver { #indexshuffleblockresolver }

`IndexShuffleBlockResolver` 是一种 [ShuffleBlockResolver](ShuffleBlockResolver.md)，它管理 shuffle 数据块的数据，并借助 **shuffle 索引文件** 加快对 shuffle 数据的访问。

## 创建实例 { #creating-instance }

创建 `IndexShuffleBlockResolver` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="_blockManager"><span id="blockManager"> [BlockManager](../storage/BlockManager.md)

以下情况会创建 `IndexShuffleBlockResolver`：

* [创建](SortShuffleManager.md#shuffleBlockResolver) `SortShuffleManager` 时
* 调用 `LocalDiskShuffleExecutorComponents` 的 [initializeExecutor](LocalDiskShuffleExecutorComponents.md#initializeExecutor) 时

![IndexShuffleBlockResolver 与 SortShuffleManager](../images/shuffle/IndexShuffleBlockResolver-SortShuffleManager.png)

## <span id="getStoredShuffles"> getStoredShuffles { #getstoredshuffles }

```scala
getStoredShuffles(): Seq[ShuffleBlockInfo]
```

`getStoredShuffles` 是 [MigratableResolver](MigratableResolver.md#getStoredShuffles) 抽象的一部分。

`getStoredShuffles`……FIXME

## <span id="putShuffleBlockAsStream"> putShuffleBlockAsStream { #putshuffleblockasstream }

```scala
putShuffleBlockAsStream(
  blockId: BlockId,
  serializerManager: SerializerManager): StreamCallbackWithID
```

`putShuffleBlockAsStream` 是 [MigratableResolver](MigratableResolver.md#putShuffleBlockAsStream) 抽象的一部分。

`putShuffleBlockAsStream`……FIXME

## <span id="getMigrationBlocks"> getMigrationBlocks { #getmigrationblocks }

```scala
getMigrationBlocks(
  shuffleBlockInfo: ShuffleBlockInfo): List[(BlockId, ManagedBuffer)]
```

`getMigrationBlocks` 是 [MigratableResolver](MigratableResolver.md#getMigrationBlocks) 抽象的一部分。

`getMigrationBlocks`……FIXME

## <span id="writeIndexFileAndCommit"> 写入 Shuffle 索引文件和数据文件 { #writing-shuffle-index-and-data-files }

```scala
writeIndexFileAndCommit(
  shuffleId: Int,
  mapId: Long,
  lengths: Array[Long],
  dataTmp: File): Unit
```

`writeIndexFileAndCommit` 查找输入的 `shuffleId` 和 `mapId` 对应的[索引](#getIndexFile)文件和[数据](#getDataFile)文件。

`writeIndexFileAndCommit` 在索引文件所在的目录中创建一个临时文件，并写入偏移量。偏移量从 0 开始，依次累加输入 `lengths` 中的值，最后一个偏移量对应输出文件的末尾。

!!! NOTE
    这些偏移量恰好就是输入 `lengths` 中的大小。

![writeIndexFileAndCommit 与 shuffle 索引文件中的偏移量](../images/shuffle/IndexShuffleBlockResolver-writeIndexFileAndCommit.png)

`writeIndexFileAndCommit`……FIXME（待审校）

`writeIndexFileAndCommit` 为输入的 `shuffleId` 和 `mapId` <<getDataFile, 获取 shuffle 数据块的数据文件>>。

`writeIndexFileAndCommit` <<checkIndexAndDataFile, 检查给定的索引文件和数据文件是否相互匹配>>（即 _一致性检查_）。

如果一致性检查失败，说明同一任务的另一次尝试已经成功写入了 map 输出，因此会删除输入的 `dataTmp` 和临时索引文件（它们已不再正确）。

如果一致性检查成功，已存在的索引文件和数据文件会被删除，临时索引文件和数据文件则“转正”，即重命名为最终名称。

如果发生任何与 IO 相关的异常，`writeIndexFileAndCommit` 会抛出 `IOException`，消息为：

```text
fail to rename file [indexTmp] to [indexFile]
```

或

```text
fail to rename file [dataTmp] to [dataFile]
```

以下情况会使用 `writeIndexFileAndCommit`：

* 调用 `LocalDiskShuffleMapOutputWriter` 的 [commitAllPartitions](LocalDiskShuffleMapOutputWriter.md#commitAllPartitions) 时
* 调用 `LocalDiskSingleSpillMapOutputWriter` 的 [transferMapSpillFile](LocalDiskSingleSpillMapOutputWriter.md#transferMapSpillFile) 时

## <span id="removeDataByMap"> 删除 Shuffle 索引文件和数据文件 { #removing-shuffle-index-and-data-files }

```scala
removeDataByMap(
  shuffleId: Int,
  mapId: Long): Unit
```

`removeDataByMap` 先[查找](#getDataFile)并删除输入的 `shuffleId` 和 `mapId` 所对应的 shuffle 数据文件，再[查找](#getIndexFile)并删除 shuffle 数据索引文件。

以下情况会使用 `removeDataByMap`：

* 请求 `SortShuffleManager` [注销 shuffle](SortShuffleManager.md#unregisterShuffle)（并从 shuffle 系统中移除该 shuffle）时

## <span id="getIndexFile"> 创建 Shuffle 数据块索引文件 { #creating-shuffle-block-index-file }

```scala
getIndexFile(
  shuffleId: Int,
  mapId: Long,
  dirs: Option[Array[String]] = None): File
```

`getIndexFile` 创建一个 [ShuffleIndexBlockId](../storage/BlockId.md#ShuffleIndexBlockId)。

定义了本地目录 `dirs` 时，`getIndexFile` 根据文件名和 [spark.diskStore.subDirectories](../configuration-properties.md#DISKSTORE_SUB_DIRECTORIES) 的设置，把 `ShuffleIndexBlockId` 的[索引文件放到](ExecutorDiskUtils.md#getFile)这些本地目录中。

否则（没有本地目录时），`getIndexFile` 请求 [BlockManager](#blockManager) 中的 [DiskBlockManager](../storage/BlockManager.md#diskBlockManager) [获取数据文件](../storage/DiskBlockManager.md#getFile)。

以下情况会使用 `getIndexFile`：

* 调用 `IndexShuffleBlockResolver` 的 [getBlockData](#getBlockData)、[removeDataByMap](#removeDataByMap)、[putShuffleBlockAsStream](#putShuffleBlockAsStream)、[getMigrationBlocks](#getMigrationBlocks)、[writeIndexFileAndCommit](#writeIndexFileAndCommit) 时
* 调用 `FallbackStorage` 的 [copy](../storage/FallbackStorage.md#copy) 时

## <span id="getDataFile"> 创建 Shuffle 数据块的数据文件 { #creating-shuffle-block-data-file }

``` { .scala .annotate }
getDataFile(
  shuffleId: Int,
  mapId: Long): File // (1)
getDataFile(
  shuffleId: Int,
  mapId: Long,
  dirs: Option[Array[String]]): File
```

1. `dirs` 为 `None`（未定义）

`getDataFile` 创建一个 [ShuffleDataBlockId](../storage/BlockId.md#ShuffleDataBlockId)。

定义了本地目录 `dirs` 时，`getDataFile` 根据文件名和 [spark.diskStore.subDirectories](../configuration-properties.md#DISKSTORE_SUB_DIRECTORIES) 的设置，把 `ShuffleDataBlockId` 的[数据文件放到](ExecutorDiskUtils.md#getFile)这些本地目录中。

否则（没有本地目录时），`getDataFile` 请求 [BlockManager](#blockManager) 中的 [DiskBlockManager](../storage/BlockManager.md#diskBlockManager) [获取数据文件](../storage/DiskBlockManager.md#getFile)。

以下情况会使用 `getDataFile`：

* 调用 `IndexShuffleBlockResolver` 的 [getBlockData](#getBlockData)、[removeDataByMap](#removeDataByMap)、[putShuffleBlockAsStream](#putShuffleBlockAsStream)、[getMigrationBlocks](#getMigrationBlocks)、[writeIndexFileAndCommit](#writeIndexFileAndCommit) 时
* [创建](LocalDiskShuffleMapOutputWriter.md#outputFile) `LocalDiskShuffleMapOutputWriter` 时
* 调用 `LocalDiskSingleSpillMapOutputWriter` 的 [transferMapSpillFile](LocalDiskSingleSpillMapOutputWriter.md#transferMapSpillFile) 时
* 调用 `FallbackStorage` 的 [copy](../storage/FallbackStorage.md#copy) 时

## <span id="getBlockData"> 创建用于读取 Shuffle 数据块的数据文件的 ManagedBuffer { #creating-managedbuffer-to-read-shuffle-block-data-file }

```scala
getBlockData(
  blockId: BlockId,
  dirs: Option[Array[String]]): ManagedBuffer
```

`getBlockData` 是 [ShuffleBlockResolver](ShuffleBlockResolver.md#getBlockData) 抽象的一部分。

`getBlockData`……FIXME

## <span id="checkIndexAndDataFile"> 检查 Shuffle 索引文件和数据文件的一致性 { #checking-consistency-of-shuffle-index-and-data-files }

```scala
checkIndexAndDataFile(
  index: File,
  data: File,
  blocks: Int): Array[Long]
```

!!! danger
    待审校

`checkIndexAndDataFile` 首先检查输入的 `index` 文件大小是否恰好等于输入的 `blocks` 乘以 `8`。

如果这两个数不一致，也就是 shuffle 索引文件和数据文件不匹配，`checkIndexAndDataFile` 返回 `null`。

`checkIndexAndDataFile` 读取 shuffle `index` 文件，把偏移量转换为每个数据块的长度。

`checkIndexAndDataFile` 确保输入的 shuffle `data` 文件大小恰好等于各数据块长度之和。

如果数据文件大小与各数据块长度之和相等，`checkIndexAndDataFile` 返回各数据块的长度，否则返回 `null`。

## <span id="transportConf"> TransportConf { #transportconf }

`IndexShuffleBlockResolver` 在[创建](#creating-instance)时为 **shuffle** 模块[创建一个 TransportConf](../network/SparkTransportConf.md#fromSparkConf)。

`transportConf` 用于 [getMigrationBlocks](#getMigrationBlocks) 和 [getBlockData](#getBlockData)。

## 日志 { #logging }

为 `org.apache.spark.shuffle.IndexShuffleBlockResolver` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.shuffle.IndexShuffleBlockResolver=ALL
```

参见[日志](../spark-logging.md)。

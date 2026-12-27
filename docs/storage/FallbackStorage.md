# FallbackStorage { #fallbackstorage }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`FallbackStorage` 是 executor 下线（decommission）时使用的后备存储，用于把 shuffle 数据块保存到一个 Hadoop 支持的文件系统中。它既可以直接作为迁移目标，也可以在向其他 executor 迁移失败时接收数据块。

`FallbackStorage` 只在设置了配置属性 `spark.storage.decommission.fallbackStorage.path` 时使用。

## 创建实例 { #creating-instance }

创建 `FallbackStorage` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)（必须包含 `spark.app.id` 和 `spark.storage.decommission.fallbackStorage.path`）

创建 [BlockManagerDecommissioner](BlockManagerDecommissioner.md) 时，如果设置了后备存储路径，就会创建 `FallbackStorage`。

## 占位的 BlockManagerId { #FALLBACK_BLOCK_MANAGER_ID }

`FallbackStorage` 用一个固定的 [BlockManagerId](BlockManagerId.md) 表示后备存储，其 executor ID 为 `fallback`，主机名为 `remote`。

创建 [SparkContext](../SparkContext.md) 时，如果设置了后备存储路径，会用 `registerBlockManagerIfNeeded` 向 [BlockManagerMaster](BlockManagerMaster.md) 注册这个占位的 `BlockManagerId`。这样，后备存储就能作为一个迁移目标出现。

## 复制 shuffle 数据块 { #copy }

```scala
copy(
  shuffleBlockInfo: ShuffleBlockInfo,
  bm: BlockManager): Unit
```

如果给定 shuffle 数据块的索引文件存在，`copy` 就把索引文件和数据文件（如果存在）复制到后备存储，路径为：

```text
[fallbackStorage.path]/[appId]/[shuffleId]/[文件名的哈希值]/[文件名]
```

然后，`copy` 向 [BlockManagerMaster](BlockManagerMaster.md) 报告已复制的文件现在位于[占位的 BlockManagerId](#FALLBACK_BLOCK_MANAGER_ID)。

`copy` 只支持 [IndexShuffleBlockResolver](../shuffle/IndexShuffleBlockResolver.md)。对于其他 [MigratableResolver](../shuffle/MigratableResolver.md)，只记录一条 WARN 日志，不复制。

[ShuffleMigrationRunnable](ShuffleMigrationRunnable.md) 迁移 shuffle 数据块时使用 `copy`。

## 读取数据块 { #read }

```scala
read(
  conf: SparkConf,
  blockId: BlockId): ManagedBuffer
```

`read` 先从后备存储中的索引文件读出数据块的偏移量，再从数据文件中把对应的内容读入内存。

`read` 支持 `ShuffleBlockId` 和 `ShuffleBlockBatchId`。

[BlockManager](BlockManager.md) 读取本地 shuffle 数据块失败（`IOException`）时，如果设置了后备存储路径，就会使用 `read`。[ShuffleBlockFetcherIterator](ShuffleBlockFetcherIterator.md) 把位于后备存储的数据块当作本地数据块处理，因此也会走这条路径。

## 清理 { #cleanUp }

```scala
cleanUp(
  conf: SparkConf,
  hadoopConf: Configuration,
  shuffleId: Option[Int] = None): Unit
```

`cleanUp` 删除当前应用程序（或给定 shuffle）在后备存储中的目录。

只有启用了配置属性 `spark.storage.decommission.fallbackStorage.cleanUp`（默认值：`false`）时才会执行清理。

以下情况会使用 `cleanUp`：

* [停止 SparkContext](../SparkContext.md) 时
* 后备存储的 RPC 端点引用收到 `RemoveShuffle` 消息时

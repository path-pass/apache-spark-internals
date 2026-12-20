# MigratableResolver { #migratableresolver }

`MigratableResolver` 是对[解析器](#implementations)的[抽象](#contract)，这些解析器让 Spark 能够迁移 shuffle 数据块。

## 契约 { #contract }

### <span id="getMigrationBlocks"> getMigrationBlocks { #getmigrationblocks }

```scala
getMigrationBlocks(
  shuffleBlockInfo: ShuffleBlockInfo): List[(BlockId, ManagedBuffer)]
```

以下情况会使用：

* 调用 `ShuffleMigrationRunnable` 的 [run](../storage/ShuffleMigrationRunnable.md#run) 时

### <span id="getStoredShuffles"> getStoredShuffles { #getstoredshuffles }

```scala
getStoredShuffles(): Seq[ShuffleBlockInfo]
```

以下情况会使用：

* 调用 `BlockManagerDecommissioner` 的 [refreshOffloadingShuffleBlocks](../storage/BlockManagerDecommissioner.md#refreshOffloadingShuffleBlocks) 时

### <span id="putShuffleBlockAsStream"> putShuffleBlockAsStream { #putshuffleblockasstream }

```scala
putShuffleBlockAsStream(
  blockId: BlockId,
  serializerManager: SerializerManager): StreamCallbackWithID
```

以下情况会使用：

* 调用 `BlockManager` 的 [putBlockDataAsStream](../storage/BlockManager.md#putBlockDataAsStream) 时

## 实现 { #implementations }

* [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md)

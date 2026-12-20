= [[ShuffleBlockResolver]] ShuffleBlockResolver

*ShuffleBlockResolver* 是对 <<implementations, shuffle 数据块解析器>>的 <<contract, 抽象>>，storage:BlockManager.md[BlockManager] 用它根据逻辑 shuffle 数据块标识符（即 map、reduce 和 shuffle）<<getBlockData, 获取 shuffle 数据块的数据>>。

NOTE: shuffle 数据块的数据文件通常称为 *map 输出文件*。

[[implementations]]
NOTE: shuffle:IndexShuffleBlockResolver.md[IndexShuffleBlockResolver] 是 Apache Spark 中默认且唯一已知的 ShuffleBlockResolver。

[[contract]]
.ShuffleBlockResolver 契约
[cols="1m,3",options="header",width="100%"]
|===
| 方法
| 说明

| getBlockData
a| [[getBlockData]]

[source, scala]
----
getBlockData(
  blockId: ShuffleBlockId): ManagedBuffer
----

以 `ManagedBuffer` 的形式获取给定 storage:BlockId.md#ShuffleBlockId[数据块]的数据（该数据块由 `shuffleId`、`mapId` 和 `reduceId` 组成的元组标识）。

请求 `BlockManager` 获取 storage:BlockManager.md#getLocalBytes[本地 block manager 中的数据块内容]和 storage:BlockManager.md#getBlockData[数据块内容]时会使用

| stop
a| [[stop]]

[source, scala]
----
stop(): Unit
----

停止 `ShuffleBlockResolver`

调用 `SortShuffleManager` 的 SortShuffleManager.md#stop[stop] 时会使用

|===

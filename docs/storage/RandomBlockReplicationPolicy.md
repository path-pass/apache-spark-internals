# RandomBlockReplicationPolicy { #randomblockreplicationpolicy }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`RandomBlockReplicationPolicy` 是一种 [BlockReplicationPolicy](BlockReplicationPolicy.md)，它从候选的 [BlockManager](BlockManager.md) 中随机选取复制目标。

`RandomBlockReplicationPolicy` 是配置属性 `spark.storage.replication.policy` 的默认值。

## prioritize { #prioritize }

```scala
prioritize(
  blockManagerId: BlockManagerId,
  peers: Seq[BlockManagerId],
  peersReplicatedTo: mutable.HashSet[BlockManagerId],
  blockId: BlockId,
  numReplicas: Int): List[BlockManagerId]
```

`prioritize` 是 [BlockReplicationPolicy](BlockReplicationPolicy.md#prioritize) 抽象的一部分。

`prioritize` 用 `blockId` 的哈希值作为随机数种子，因此在数据块、候选列表（包括顺序）和 `numReplicas` 都相同时，结果是确定的：

* 候选数量多于 `numReplicas` 时，随机抽取 `numReplicas` 个
* 否则，把所有候选随机打乱后返回。如果候选数量少于 `numReplicas`，还会记录一条 WARN 日志

!!! note

    `RandomBlockReplicationPolicy` 不考虑主机或机架的分布，也不使用参数 `peersReplicatedTo`。

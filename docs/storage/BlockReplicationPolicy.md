# BlockReplicationPolicy { #blockreplicationpolicy }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`BlockReplicationPolicy` 是对数据块[复制策略](#implementations)的[抽象](#contract)，用于决定把数据块优先复制到哪些 [BlockManager](BlockManager.md)。

使用哪种策略由配置属性 `spark.storage.replication.policy` 指定（默认值：[RandomBlockReplicationPolicy](RandomBlockReplicationPolicy.md)）。

## 契约 { #contract }

### prioritize { #prioritize }

```scala
prioritize(
  blockManagerId: BlockManagerId,
  peers: Seq[BlockManagerId],
  peersReplicatedTo: mutable.HashSet[BlockManagerId],
  blockId: BlockId,
  numReplicas: Int): List[BlockManagerId]
```

参数 | 说明
-----|-----
`blockManagerId` | 当前 `BlockManager` 的 ID
`peers` | 候选的 `BlockManager`
`peersReplicatedTo` | 已经复制到的 `BlockManager`
`blockId` | 要复制的数据块，也可以用作随机数种子
`numReplicas` | 本次要选取多少个复制目标

返回按优先级从高到低排列的 `BlockManager` 列表。

[BlockManager](BlockManager.md) 复制数据块时使用 `prioritize`，并按返回的顺序逐个复制，直到副本数达到要求、候选列表耗尽，或失败次数超过配置属性 `spark.storage.maxReplicationFailures`。如果某次复制失败（`InterruptedException` 除外，它会被直接重新抛出），会重新获取候选列表（排除已成功和已失败的 `BlockManager`），再次调用 `prioritize`。

首次调用时，`numReplicas` 是存储级别的副本数减 1；失败后再次调用时，还会减去已经复制到的 `BlockManager` 的数量。

## 实现 { #implementations }

* [RandomBlockReplicationPolicy](RandomBlockReplicationPolicy.md)
* <span id="BasicBlockReplicationPolicy"> `BasicBlockReplicationPolicy`：模仿 HDFS 的副本放置方式。有拓扑信息时，根据已有副本的分布，依次补上同机架（不同主机）和其他机架的节点各一个（已有的不再选），其余随机选取；没有拓扑信息时，完全随机选取

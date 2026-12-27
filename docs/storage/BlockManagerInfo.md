# BlockManagerInfo

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

*BlockManagerInfo* 是 driver 端保存的、关于某一个 [BlockManager](BlockManager.md) 的信息：它的内存用量，以及它持有的各个数据块的状态。

## 创建实例 { #creating-instance }

创建 `BlockManagerInfo` 需要以下参数：

* <span id="blockManagerId"> [BlockManagerId](BlockManagerId.md)
* <span id="timeMs"> 注册时间（毫秒）
* <span id="maxOnHeapMem"> 最大堆内存储内存
* <span id="maxOffHeapMem"> 最大堆外存储内存
* <span id="storageEndpoint"> 该 `BlockManager` 的 RPC 端点引用（[RpcEndpointRef](../rpc/RpcEndpointRef.md)）
* <span id="externalShuffleServiceBlockStatus"> 同一主机上的外部 shuffle 服务的数据块状态（可选）

[BlockManagerMasterEndpoint](BlockManagerMasterEndpoint.md) 注册一个新的 `BlockManager` 时，会创建 `BlockManagerInfo`。

所有 `BlockManagerInfo` 保存在 `blockManagerInfo` 注册表中（以 `BlockManagerId` 为键）。该注册表由 [BlockManagerMasterEndpoint](BlockManagerMasterEndpoint.md) 和 [BlockManagerMasterHeartbeatEndpoint](BlockManagerMasterHeartbeatEndpoint.md) 共用。

## 内部属性 { #internal-properties }

属性 | 初始值 | 说明
-----|--------|-----
<span id="_blocks"> `_blocks` | 空 | 每个 [BlockId](BlockId.md) 对应的 `BlockStatus`
<span id="_remainingMem"> `_remainingMem` | 堆内与堆外最大内存之和 | 剩余的存储内存
<span id="_lastSeenMs"> `_lastSeenMs` | [timeMs](#timeMs) | 最近一次收到心跳或数据块更新的时间

## 更新数据块信息 { #updateBlockInfo }

```scala
updateBlockInfo(
  blockId: BlockId,
  storageLevel: StorageLevel,
  memSize: Long,
  diskSize: Long): Unit
```

`updateBlockInfo` 先更新[最近一次的时间](#_lastSeenMs)，再根据给定的 [StorageLevel](StorageLevel.md) 处理：

* 存储级别有效时（使用内存或磁盘，且副本数大于 0），登记该数据块的新状态。如果使用内存，则从[剩余内存](#_remainingMem)中扣除 `memSize`
* 存储级别无效、而该数据块已登记时，移除该数据块

如果数据块之前登记为使用内存，会先归还它占用的内存。

如果指定了 [externalShuffleServiceBlockStatus](#externalShuffleServiceBlockStatus)，还会在其中登记占用磁盘空间的非广播数据块；移除数据块时也会同步移除。

[BlockManagerMasterEndpoint](BlockManagerMasterEndpoint.md) 处理 `UpdateBlockInfo` 消息时使用 `updateBlockInfo`（shuffle 数据块除外，它们另行处理）。

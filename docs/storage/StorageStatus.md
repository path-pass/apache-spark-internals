# StorageStatus { #StorageStatus }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`StorageStatus` 是一个开发者 API，Spark 用它在各服务之间传递有关 Spark 应用程序中已注册 [BlockManager](BlockManager.md) 的信息，信息量以“刚好够用”为限。这些信息主要供 [Web UI](../webui/index.md) 或 [SparkListener](../SparkListener.md) 等用于监控。

!!! note

    有两种方式可以访问 Spark 应用程序中所有已知 `BlockManagers` 的 `StorageStatus`：

    * [SparkContext.getExecutorStorageStatus](../SparkContext.md)

    * 作为 [SparkListener](../SparkListener.md)，拦截 [onBlockManagerAdded](../SparkListener.md) 和 [onBlockManagerRemoved](../SparkListener.md) 事件

以下情况会[创建](#creating-instance) `StorageStatus`：

* [从 `BlockManagerMasterEndpoint` 获取](BlockManagerMasterEndpoint.md#storageStatus) Spark 应用程序中每个 [BlockManager](BlockManager.md) 的存储状态时

<span id="internal-registries"></span>

**StorageStatus 的内部注册表和计数器**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="_nonRddBlocks"></span> `_nonRddBlocks`

</td>
<td markdown="block">

以 `BlockId` 为键的 `BlockIds` 查找表。

以下情况会使用：

* [注册](#addBlock)和[获取](#getBlock)非 RDD 数据块的状态时
* 获取所有数据块时（`blocks`）

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="_rddBlocks"></span> `_rddBlocks`

</td>
<td markdown="block">

以 RDD ID 为键的查找表，记录 `BlockIds` 及其对应的 `BlockStatus`。

以下情况会使用：

* [注册](#addBlock)和[获取](#getBlock) RDD 数据块的状态时
* 获取所有 RDD 数据块（`rddBlocks`）或所有数据块（`blocks`）时
* 计算磁盘用量时（`diskUsed`）

</td>
</tr>
</table>

## 内部方法 `updateStorageInfo` { #updateStorageInfo }

```scala
updateStorageInfo(
  blockId: BlockId,
  newBlockStatus: BlockStatus): Unit
```

`updateStorageInfo`……FIXME

!!! note

    [注册数据块状态](#addBlock)时使用 `updateStorageInfo`。

## 创建 StorageStatus 实例 { #creating-instance }

创建 `StorageStatus` 需要以下参数：

* <span id="blockManagerId"></span> [BlockManagerId](BlockManagerId.md)
* <span id="maxMem"></span> 最大内存，即 [`BlockManager` 上可用于存储的堆内和堆外内存总量](BlockManager.md#maxMemory)

`StorageStatus` 会初始化[内部注册表和计数器](#internal-registries)。

## 获取 RDD 的数据块：`rddBlocksById` 方法 { #rddBlocksById }

```scala
rddBlocksById(rddId: Int): Map[BlockId, BlockStatus]
```

`rddBlocksById` 返回属于 ID 为 `rddId` 的 RDD 的数据块，即各个 `BlockId` 及其状态 `BlockStatus`。

## 从内部注册表中移除数据块：内部方法 `removeBlock` { #removeBlock }

```scala
removeBlock(blockId: BlockId): Option[BlockStatus]
```

`removeBlock` 从注册表 [_rddBlocks](#_rddBlocks) 中移除 `blockId` 并返回它。

在内部，`removeBlock` 将 `blockId` 对应的[数据块状态更新](#updateStorageInfo)为空，表示该数据块已移除。

`removeBlock` 根据 [BlockId](BlockId.md) 是否为 `RDDBlockId`，采取不同的处理方式。

对于 `RDDBlockId`，`removeBlock` 在 [_rddBlocks](#_rddBlocks) 中找到该 RDD 并移除 `blockId`。如果该 RDD 已没有注册的数据块，`removeBlock` 会把这个 RDD 从 [_rddBlocks](#_rddBlocks) 中彻底移除。

对于非 ``RDDBlockId``，`removeBlock` 从注册表 [_nonRddBlocks](#_nonRddBlocks) 中移除 `blockId`。

## 注册数据块状态：`addBlock` 方法 { #addBlock }

```scala
addBlock(
  blockId: BlockId,
  blockStatus: BlockStatus): Unit
```

`addBlock`……FIXME

!!! note

    [创建](#creating-instance) `StorageStatus` 并传入初始数据块时使用 `addBlock`。

## `getBlock` 方法 { #getBlock }

```scala
getBlock(blockId: BlockId): Option[BlockStatus]
```

`getBlock`……FIXME

!!! note

    [更新存储信息](#updateStorageInfo)，需要获取数据块原来的状态时使用 `getBlock`。

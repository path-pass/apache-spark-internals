# BlockManagerMaster { #blockmanagermaster }

`BlockManagerMaster` 运行在 driver 和 executor 上，用于在 Spark 应用程序中交换数据块元数据，即状态和位置。

`BlockManagerMaster` 使用 [BlockManagerMasterEndpoint](BlockManagerMasterEndpoint.md)，它在 driver 上注册为 RPC 端点 **BlockManagerMaster**，各 executor 持有该端点的引用。executor 借助它发送数据块状态更新，从而让 driver 跟踪数据块的状态和位置。

## 创建实例 { #creating-instance }

创建 `BlockManagerMaster` 需要以下参数：

* [Driver 端点](#driverEndpoint)
* [心跳端点](#driverHeartbeatEndPoint)
* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="isDriver"> `isDriver` 标志，表示是为 driver 还是为 executor 创建

以下情况会创建 `BlockManagerMaster`：

* 使用 `SparkEnv` 工具[创建 SparkEnv](../SparkEnv.md#create)，进而创建 [BlockManager](BlockManager.md) 时

### <span id="driverEndpoint"> Driver 端点 { #driver-endpoint }

[创建](#creating-instance) `BlockManagerMaster` 时，会传入 driver 上 [BlockManagerMaster RPC 端点](BlockManagerMasterEndpoint.md)的 [RpcEndpointRef](../rpc/RpcEndpointRef.md)。

### <span id="driverHeartbeatEndPoint"> 心跳端点 { #heartbeat-endpoint }

[创建](#creating-instance) `BlockManagerMaster` 时，会传入 driver 上 [BlockManagerMasterHeartbeat RPC 端点](BlockManagerMasterHeartbeatEndpoint.md)的 [RpcEndpointRef](../rpc/RpcEndpointRef.md)。

该端点主要在以下情况下使用：

* 调用 `DAGScheduler` 的 [executorHeartbeatReceived](../scheduler/DAGScheduler.md#executorHeartbeatReceived) 时

## <span id="registerBlockManager"> 向 driver 注册（executor 上的）BlockManager { #registering-blockmanager-on-executor-with-driver }

```scala
registerBlockManager(
  id: BlockManagerId,
  localDirs: Array[String],
  maxOnHeapMemSize: Long,
  maxOffHeapMemSize: Long,
  storageEndpoint: RpcEndpointRef): BlockManagerId
```

`registerBlockManager` 会记录如下 INFO 日志（其中包含给定的 [BlockManagerId](BlockManagerId.md)）：

```text
Registering BlockManager [id]
```

![向 driver 注册 BlockManager](../images/storage/BlockManagerMaster-RegisterBlockManager.png)

`registerBlockManager` 借助 [BlockManagerMaster RPC 端点](#driverEndpoint)，以阻塞方式[发送](../rpc/RpcEndpointRef.md#askSync) [RegisterBlockManager](BlockManagerMasterEndpoint.md#RegisterBlockManager) 消息，通知 driver 该 [BlockManagerId](BlockManagerId.md) 请求注册。

!!! note
    输入参数 `maxMemSize` 是 `BlockManager` 上[可用于存储的堆内和堆外内存总量](BlockManager.md#maxMemory)。

`registerBlockManager` 一直等到收到确认，确认内容是一个可能已更新的 [BlockManagerId](BlockManagerId.md)。

最后，`registerBlockManager` 会记录如下 INFO 日志，并返回收到的 [BlockManagerId](BlockManagerId.md)。

```text
Registered BlockManager [updatedId]
```

以下情况会使用 `registerBlockManager`：

* 调用 `BlockManager` 的 [initialize](BlockManager.md#initialize) 和 [reregister](BlockManager.md#reregister) 时
* 使用 `FallbackStorage` 工具执行 [registerBlockManagerIfNeeded](FallbackStorage.md#registerBlockManagerIfNeeded) 时

## <span id="getLocations-blockid"> 查找单个数据块的位置 { #finding-block-locations-for-single-block }

```scala
getLocations(
  blockId: BlockId): Seq[BlockManagerId]
```

`getLocations` 借助 [BlockManagerMaster RPC 端点](#driverEndpoint)向 driver 请求给定 [BlockId](BlockId.md) 的 [BlockManagerId](BlockManagerId.md)，即以阻塞方式[发送](../rpc/RpcEndpointRef.md#askSync) [GetLocations](BlockManagerMasterEndpoint.md#GetLocations) 消息。

以下情况会使用 `getLocations`：

* 调用 `BlockManager` 的 [fetchRemoteManagedBuffer](BlockManager.md#fetchRemoteManagedBuffer) 时
* 请求 `BlockManagerMaster` [判断是否包含某个 BlockId](BlockManagerMaster.md#contains)时

## <span id="getLocations-array-blockid"> 查找多个数据块的位置 { #finding-block-locations-for-multiple-blocks }

```scala
getLocations(
  blockIds: Array[BlockId]): IndexedSeq[Seq[BlockManagerId]]
```

`getLocations` 借助 [BlockManagerMaster RPC 端点](#driverEndpoint)向 driver 请求与各个给定的 [BlockId](BlockId.md) 对应的 [BlockManagerId](BlockManagerId.md) 列表，即以阻塞方式[发送](../rpc/RpcEndpointRef.md#askSync) [GetLocationsMultipleBlockIds](BlockManagerMasterEndpoint.md#GetLocationsMultipleBlockIds) 消息。

以下情况会使用 `getLocations`：

* 从 `DAGScheduler` 获取[已缓存 RDD 分区所在的 BlockManager（executor）](../scheduler/DAGScheduler.md#getCacheLocs)时
* 调用 `BlockManager` 的 [getLocationBlockIds](BlockManager.md#getLocationBlockIds) 时
* 使用 `BlockManager` 工具执行 [blockIdsToLocations](BlockManager.md#blockIdsToLocations) 时

## <span id="contains"> contains { #contains }

```scala
contains(
  blockId: BlockId): Boolean
```

如果至少有一个 [executor](#getLocations) 存有给定 [BlockId](BlockId.md) 对应的数据块，`contains` 返回 `true`。

以下情况会使用 `contains`：

* 调用 `LocalRDDCheckpointData` 的 [doCheckpoint](../rdd/LocalRDDCheckpointData.md#doCheckpoint) 时

## 日志 { #logging }

为 `org.apache.spark.storage.BlockManagerMaster` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.storage.BlockManagerMaster=ALL
```

参见[日志](../spark-logging.md)。

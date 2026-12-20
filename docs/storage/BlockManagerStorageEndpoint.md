# BlockManagerStorageEndpoint { #blockmanagerstorageendpoint }

`BlockManagerStorageEndpoint` 是一种 [IsolatedRpcEndpoint](../rpc/RpcEndpoint.md#IsolatedRpcEndpoint)。

## 创建实例 { #creating-instance }

创建 `BlockManagerStorageEndpoint` 需要以下参数：

* <span id="rpcEnv"> [RpcEnv](../rpc/RpcEnv.md)
* <span id="blockManager"> [BlockManager](BlockManager.md)
* <span id="mapOutputTracker"> [MapOutputTracker](../scheduler/MapOutputTracker.md)

以下情况会创建 `BlockManagerStorageEndpoint`：

* [创建](BlockManager.md#storageEndpoint) `BlockManager` 时

## 消息 { #messages }

### <span id="DecommissionBlockManager"> DecommissionBlockManager { #decommissionblockmanager }

收到该消息时，`receiveAndReply` 会调用 [BlockManager](#blockManager) 的 [decommissionSelf](BlockManager.md#decommissionSelf)。

调用 `BlockManager` 的 [decommissionBlockManager](BlockManager.md#decommissionBlockManager) 时，会发送 `DecommissionBlockManager`。

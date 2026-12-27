# BlockManagerMasterHeartbeatEndpoint { #blockmanagermasterheartbeatendpoint }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`BlockManagerMasterHeartbeatEndpoint` 是 driver 上专门处理 [BlockManager](BlockManager.md) 心跳的 `ThreadSafeRpcEndpoint`（见 [RpcEndpoint](../rpc/RpcEndpoint.md)）。

出于性能考虑，心跳从 [BlockManagerMasterEndpoint](BlockManagerMasterEndpoint.md) 中分离出来，由该端点单独处理。

`BlockManagerMasterHeartbeatEndpoint` 以 `BlockManagerMasterHeartbeat` 为名注册。

## 创建实例 { #creating-instance }

创建 `BlockManagerMasterHeartbeatEndpoint` 需要以下参数：

* <span id="rpcEnv"> [RpcEnv](../rpc/RpcEnv.md)
* <span id="isLocal"> `isLocal` 标志（是否为 local 模式）
* <span id="blockManagerInfo"> 以 [BlockManagerId](BlockManagerId.md) 为键的 [BlockManagerInfo](BlockManagerInfo.md) 注册表，与 [BlockManagerMasterEndpoint](BlockManagerMasterEndpoint.md) 共用

在 driver 上创建 [SparkEnv](../SparkEnv.md) 时，会创建 `BlockManagerMasterHeartbeatEndpoint`。

## 消息 { #messages }

### BlockManagerHeartbeat { #BlockManagerHeartbeat }

如果给定的 `BlockManagerId` 已经登记，就更新它[最近一次的时间](BlockManagerInfo.md#_lastSeenMs)，并回复 `true`。

如果尚未登记，回复 `false`，表示该 `BlockManager` 应重新注册。driver 自己的 `BlockManager` 在非 local 模式下例外，回复 `true`。

[DAGScheduler](../scheduler/DAGScheduler.md) 处理 executor 的心跳时，会发送 `BlockManagerHeartbeat`。

### StopBlockManagerMaster { #StopBlockManagerMaster }

停止该端点，并回复 `true`。

在 driver 上停止 [BlockManagerMaster](BlockManagerMaster.md) 时，会发送 `StopBlockManagerMaster`。

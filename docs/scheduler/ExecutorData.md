# ExecutorData { #executordata }

`ExecutorData` 是 executor 的元数据：

* <span id="executorEndpoint"> executor 的 [RPC 端点](../rpc/RpcEndpointRef.md)
* <span id="executorAddress"> executor 的 [RpcAddress](../rpc/RpcAddress.md)
* <span id="executorHost"> executor 的主机
* <span id="freeCores"> executor 的空闲核数
* <span id="totalCores"> executor 的总核数
* <span id="logUrlMap"> executor 的日志 URL（`Map[String, String]`）
* <span id="attributes"> executor 的属性（`Map[String, String]`）
* <span id="resourcesInfo"> executor 的资源信息（`Map[String, ExecutorResourceInfo]`）
* <span id="resourceProfileId"> executor 的 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md) ID

每当 `DriverEndpoint` 处理一条 [RegisterExecutor](DriverEndpoint.md#RegisterExecutor) 消息时，都会为此次注册的 executor 创建一个 `ExecutorData`。

`CoarseGrainedSchedulerBackend` 使用 `ExecutorData` 跟踪[已注册的 executor](CoarseGrainedSchedulerBackend.md#executorDataMap)。

!!! note
    每当有 executor 注册时，[DriverEndpoint](DriverEndpoint.md#RegisterExecutor) 都会把 `ExecutorData` 作为 [SparkListenerExecutorAdded](../SparkListenerEvent.md#SparkListenerExecutorAdded) 事件的一部分发布出去。

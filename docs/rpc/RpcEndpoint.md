# RpcEndpoint { #rpcendpoint }

`RpcEndpoint` 是 [RPC 端点](#implementations)的[抽象](#contract)。这些端点注册到 [RpcEnv](#rpcEnv) 上，用于处理[单向](#receive)（即 _发送后无需等待响应_）或[双向](#receiveAndReply)消息。

## 契约 { #contract }

### <span id="onConnected"> onConnected { #onconnected }

```scala
onConnected(
  remoteAddress: RpcAddress): Unit
```

当 [RpcAddress](RpcAddress.md) 所指的远程节点与当前节点建立连接时调用

以下情况会使用：

* 请求 `Inbox` 处理 `RemoteProcessConnected` 消息时

### <span id="onDisconnected"> onDisconnected { #ondisconnected }

```scala
onDisconnected(
  remoteAddress: RpcAddress): Unit
```

以下情况会使用：

* 请求 `Inbox` 处理 `RemoteProcessDisconnected` 消息时

### <span id="onError"> onError { #onerror }

```scala
onError(
  cause: Throwable): Unit
```

以下情况会使用：

* `Inbox` 在处理消息的过程中抛出 `NonFatal` 异常时

### <span id="onNetworkError"> onNetworkError { #onnetworkerror }

```scala
onNetworkError(
  cause: Throwable,
  remoteAddress: RpcAddress): Unit
```

以下情况会使用：

* 请求 `Inbox` 处理 `RemoteProcessConnectionError` 消息时

### <span id="onStart"> onStart { #onstart }

```scala
onStart(): Unit
```

以下情况会使用：

* 请求 `Inbox` 处理 `OnStart` 消息时

### <span id="onStop"> onStop { #onstop }

```scala
onStop(): Unit
```

以下情况会使用：

* 请求 `Inbox` 处理 `OnStop` 消息时

### <span id="receive"> 处理单向消息 { #processing-one-way-messages }

```scala
receive: PartialFunction[Any, Unit]
```

以下情况会使用：

* 请求 `Inbox` 处理 `OneWayMessage` 消息时

### <span id="receiveAndReply"> 处理双向消息 { #processing-two-way-messages }

```scala
receiveAndReply(
  context: RpcCallContext): PartialFunction[Any, Unit]
```

以下情况会使用：

* 请求 `Inbox` 处理 `RpcMessage` 消息时

### <span id="rpcEnv"> RpcEnv { #rpcenv }

```scala
rpcEnv: RpcEnv
```

该 `RpcEndpoint` 注册所在的 [RpcEnv](RpcEnv.md)

## 实现 { #implementations }

* AMEndpoint
* <span id="IsolatedRpcEndpoint"> IsolatedRpcEndpoint
* [MapOutputTrackerMasterEndpoint](../scheduler/MapOutputTrackerMasterEndpoint.md)
* OutputCommitCoordinatorEndpoint
* RpcEndpointVerifier
* <span id="ThreadSafeRpcEndpoint"> ThreadSafeRpcEndpoint
* WorkerWatcher

## <span id="self"> self { #self }

```scala
self: RpcEndpointRef
```

`self` 从 [RpcEnv](#rpcEnv) 获取该 `RpcEndpoint` 的 [RpcEndpointRef](RpcEnv.md#endpointRef)。

如果 [RpcEnv](#rpcEnv) 尚未初始化，`self` 会抛出 `IllegalArgumentException`：

```text
rpcEnv has not been initialized
```

## <span id="stop"> 停止 RpcEndpoint { #stopping-rpcendpoint }

```scala
stop(): Unit
```

`stop` 请求 [RpcEnv](#rpcEnv) [停止](RpcEnv.md#stop)该 [RpcEndpoint](#self)。

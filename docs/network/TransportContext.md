# TransportContext { #transportcontext }

## 创建实例 { #creating-instance }

创建 `TransportContext` 需要以下参数：

* <span id="conf"> [TransportConf](TransportConf.md)
* <span id="rpcHandler"> `RpcHandler`
* <span id="closeIdleConnections"> `closeIdleConnections` 标志
* <span id="isClientOnly"> `isClientOnly` 标志

以下情况会创建 `TransportContext`：

* 调用 `ExternalBlockStoreClient` 的 [init](../storage/ExternalBlockStoreClient.md#init) 时
* 调用 `ExternalShuffleService` 的 [start](../external-shuffle-service/ExternalShuffleService.md#start) 时
* 调用 `NettyBlockTransferService` 的 [init](../storage/NettyBlockTransferService.md#init) 时
* [创建](../rpc/NettyRpcEnv.md#transportContext) `NettyRpcEnv` 以及调用其 [downloadClient](../rpc/NettyRpcEnv.md#downloadClient) 时
* 调用 `YarnShuffleService`（Spark on YARN）的 `serviceInit` 时

## <span id="createServer"> 创建服务器 { #creating-server }

```java
TransportServer createServer(
  int port,
  List<TransportServerBootstrap> bootstraps)
TransportServer createServer(
  String host,
  int port,
  List<TransportServerBootstrap> bootstraps)
```

`createServer` 用 [RpcHandler](#rpcHandler) 和输入参数创建一个 `TransportServer`。

以下情况会使用 `createServer`：

* 调用 `YarnShuffleService`（Spark on YARN）的 `serviceInit` 时
* 调用 `ExternalShuffleService` 的 [start](../external-shuffle-service/ExternalShuffleService.md#start) 时
* 调用 `NettyBlockTransferService` 的 [createServer](../storage/NettyBlockTransferService.md#createServer) 时
* 调用 `NettyRpcEnv` 的 [startServer](../rpc/NettyRpcEnv.md#startServer) 时

## <span id="createClientFactory"> 创建 TransportClientFactory { #creating-transportclientfactory }

```java
TransportClientFactory createClientFactory() // (1)
TransportClientFactory createClientFactory(
  List<TransportClientBootstrap> bootstraps)
```

1. 使用空的 `bootstraps`

`createClientFactory` 用当前 `TransportContext` 实例和给定的 `TransportClientBootstrap` 列表创建一个 [TransportClientFactory](TransportClientFactory.md)。

以下情况会使用 `createClientFactory`：

* 调用 `ExternalBlockStoreClient` 的 [init](../storage/ExternalBlockStoreClient.md#init) 时
* 调用 `NettyBlockTransferService` 的 [init](../storage/NettyBlockTransferService.md#init) 时
* [创建](../rpc/NettyRpcEnv.md#clientFactory) `NettyRpcEnv` 以及调用其 [downloadClient](../rpc/NettyRpcEnv.md#downloadClient) 时

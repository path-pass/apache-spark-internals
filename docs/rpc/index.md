# RPC 系统 { #rpc-system }

**RPC 系统** 是 Spark 各服务之间的通信系统。

其主要抽象是 [RpcEnv](RpcEnv.md) 和 [RpcEndpoint](RpcEndpoint.md)。

![包含 RpcEndpoint 和 RpcEndpointRef 的 RpcEnvironment](../images/rpc/rpcenv-endpoints.png)

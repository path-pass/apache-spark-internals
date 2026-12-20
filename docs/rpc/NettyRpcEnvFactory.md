# NettyRpcEnvFactory { #nettyrpcenvfactory }

`NettyRpcEnvFactory` 是用于创建[基于 Netty 的 RpcEnv](#create) 的 [RpcEnvFactory](RpcEnvFactory.md)。

## <span id="create"> 创建 RpcEnv { #creating-rpcenv }

```scala
create(
  config: RpcEnvConfig): RpcEnv
```

`create` 使用 JavaSerializer 创建一个 [JavaSerializerInstance](../serializer/JavaSerializerInstance.md)。

!!! note
    不支持 `KryoSerializer`。

create 用该 JavaSerializerInstance 创建一个 [NettyRpcEnv](NettyRpcEnv.md)。create 从给定的 [RpcEnvConfig](RpcEnvConfig.md) 中获取[对外通告地址](RpcEnvConfig.md#advertiseAddress)、[SecurityManager](RpcEnvConfig.md#securityManager) 和 [CPU 核数](RpcEnvConfig.md#numUsableCores)。

如果 [clientMode](RpcEnvConfig.md#clientMode) 没有关闭，create 就返回该 NettyRpcEnv；关闭时即为 _服务器模式_。

在服务器模式下，create 尝试在给定端口上启动 NettyRpcEnv。create 从给定的 [RpcEnvConfig](RpcEnvConfig.md) 中获取[端口](RpcEnvConfig.md#port)、[绑定地址](RpcEnvConfig.md#bindAddress)和[名称](RpcEnvConfig.md#name)，然后用该端口请求 NettyRpcEnv [启动服务器](NettyRpcEnv.md)。

create 是 [RpcEnvFactory](RpcEnvFactory.md#create) 抽象的一部分。

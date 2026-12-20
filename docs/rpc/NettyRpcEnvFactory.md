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

create 用该 JavaSerializerInstance 创建一个 rpc:NettyRpcEnv.md[]。create 从给定的 rpc:RpcEnvConfig.md[] 中获取 rpc:RpcEnvConfig.md#advertiseAddress[对外通告地址]、rpc:RpcEnvConfig.md#securityManager[SecurityManager] 和 rpc:RpcEnvConfig.md#numUsableCores[CPU 核数]。

如果 rpc:RpcEnvConfig.md#clientMode[clientMode] 没有关闭，create 就返回该 NettyRpcEnv；关闭时即为 _服务器模式_。

在服务器模式下，create 尝试在给定端口上启动 NettyRpcEnv。create 从给定的 rpc:RpcEnvConfig.md[] 中获取 rpc:RpcEnvConfig.md#port[端口]、rpc:RpcEnvConfig.md#bindAddress[绑定地址] 和 rpc:RpcEnvConfig.md#name[名称]，然后用该端口请求 NettyRpcEnv rpc:NettyRpcEnv.md#startServer[启动服务器]。

create 是 rpc:RpcEnvFactory.md#create[RpcEnvFactory] 抽象的一部分。

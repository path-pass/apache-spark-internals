# RpcEnvFactory

RpcEnvFactory 是对用于[创建 RpcEnv](#create) 的[工厂](#implementations)的抽象。

## 可用的 RpcEnvFactory { #implementations }

截至 [这次提交](https://github.com/apache/spark/commit/4f5a24d7e73104771f233af041eeba4f41675974)，[NettyRpcEnvFactory](NettyRpcEnvFactory.md) 是 Apache Spark 中默认且唯一已知的 RpcEnvFactory。

## 创建 RpcEnv { #create }

```scala
create(
  config: RpcEnvConfig): RpcEnv
```

请求 RpcEnv 工具[创建 RpcEnv](RpcEnv.md#create) 时，会使用 create。

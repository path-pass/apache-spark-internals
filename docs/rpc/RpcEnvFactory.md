= RpcEnvFactory

RpcEnvFactory 是对用于 <<create, 创建 RpcEnv>> 的 <<implementations, 工厂>> 的抽象。

== [[implementations]] 可用的 RpcEnvFactory

截至 [这次提交](https://github.com/apache/spark/commit/4f5a24d7e73104771f233af041eeba4f41675974)，rpc:NettyRpcEnvFactory.md[] 是 Apache Spark 中默认且唯一已知的 RpcEnvFactory。

== [[create]] 创建 RpcEnv

[source,scala]
----
create(
  config: RpcEnvConfig): RpcEnv
----

请求 RpcEnv 工具 rpc:RpcEnv.md#create[创建 RpcEnv] 时，会使用 create。

# RpcEndpointRef { #rpcendpointref }

`RpcEndpointRef` 是对 rpc:index.md[RpcEnv] 中某个 rpc:RpcEndpoint.md[RpcEndpoint] 的引用。

RpcEndpointRef 是可序列化的实体，因此可以通过网络发送，也可以保存起来以后使用；不过只有它所属的 `RpcEnv` 才能对它反序列化。

RpcEndpointRef 有一个 <<rpcaddress, 地址>>（Spark URL）和一个名称。

可以使用 <<send, send>> 方法向对应的 RpcEndpoint 发送异步的单向消息。

可以使用 `ask` 方法发送半同步消息，即“订阅”响应，在响应到达时收到通知；也可以使用 `askWithRetry` 方法阻塞当前调用线程，直到收到响应。

* `spark.rpc.numRetries`（默认值：`3`）：连接重试次数。
* `spark.rpc.retry.wait`（默认值：`3s`）：每次重试前等待的毫秒数。

它还会使用 rpc:index.md#endpoint-lookup-timeout[查找超时]。

== [[send]] send 方法

CAUTION: FIXME

== [[askWithRetry]] askWithRetry 方法

CAUTION: FIXME

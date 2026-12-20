# RpcAddress { #rpcaddress }

`RpcAddress` 是 RPC 系统的逻辑地址，由主机名和端口组成。

`RpcAddress` 可以编码为 `spark://host:port` 格式的 **Spark URL**。

## 创建实例 { #creating-instance }

创建 `RpcAddress` 需要以下参数：

* <span id="host"> 主机
* <span id="port"> 端口

## <span id="fromSparkURL"> 根据 Spark URL 创建 RpcAddress { #creating-rpcaddress-based-on-spark-url }

```scala
fromSparkURL(
  sparkUrl: String): RpcAddress
```

`fromSparkURL` 从输入的 Spark URL 中[提取主机和端口](../Utils.md#extractHostPortFromSparkUrl)，并创建一个 [RpcAddress](#creating-instance)。

以下情况会使用 `fromSparkURL`：

* 创建 `StandaloneAppClient`（Spark Standalone）时
* 调用 `ClientApp`（Spark Standalone）的 `start` 时
* 调用 `Worker`（Spark Standalone）的 `startRpcEnvAndEndpoint` 时

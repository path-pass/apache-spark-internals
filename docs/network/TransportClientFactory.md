# TransportClientFactory { #transportclientfactory }

## 创建实例 { #creating-instance }

创建 `TransportClientFactory` 需要以下参数：

* <span id="context"> [TransportContext](TransportContext.md)
* <span id="clientBootstraps"> `TransportClientBootstrap`s

以下情况会创建 `TransportClientFactory`：

* 从 `TransportContext` 获取 [TransportClientFactory](TransportContext.md#createClientFactory) 时

## 配置属性 { #configuration-properties }

[创建](#creating-instance)时，`TransportClientFactory` 从给定的 [TransportContext](#context) 获取 [TransportConf](TransportContext.md#getConf)，用于读取以下（配置）属性的值：

* [io.numConnectionsPerPeer](TransportConf.md#numConnectionsPerPeer)
* [io.mode](TransportConf.md#ioMode)
* [io.mode](TransportConf.md#clientThreads)
* [io.preferDirectBufs](TransportConf.md#preferDirectBufs)
* [io.retryWait](TransportConf.md#ioRetryWaitTimeMs)
* [spark.network.sharedByteBufAllocators.enabled](TransportConf.md#sharedByteBufAllocators)
* [spark.network.io.preferDirectBufs](TransportConf.md#preferDirectBufsForSharedByteBufAllocators)
* [模块名称](TransportConf.md#getModuleName)

## <span id="createClient"> 创建 TransportClient { #creating-transportclient }

```java
TransportClient createClient(
  String remoteHost,
  int remotePort) // (1)
TransportClient createClient(
  String remoteHost,
  int remotePort,
  boolean fastFail)
TransportClient createClient(
  InetSocketAddress address)
```

1. 关闭 `fastFail`

`createClient` 会记录如下 DEBUG 日志：

```text
Creating new connection to [address]
```

`createClient` 创建并初始化一个 Netty `Bootstrap`。

`createClient` 请求该 Netty `Bootstrap` 建立连接。

如果连接成功，`createClient` 会记录如下 DEBUG 日志，并调用 [TransportClientBootstrap](#clientBootstraps) 的 `doBootstrap`。

```text
Connection to [address] successful, running bootstraps...
```

最后，`createClient` 会记录如下 INFO 日志：

```text
Successfully created connection to [address] after [t] ms ([t] ms spent in bootstraps)
```

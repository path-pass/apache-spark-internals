# ExecutorLogUrlHandler { #executorlogurlhandler }

## 创建实例 { #creating-instance }

创建 `ExecutorLogUrlHandler` 需要以下参数：

* <span id="logUrlPattern"> 可选的日志 URL 模式

以下组件会创建 `ExecutorLogUrlHandler`：

* [DriverEndpoint](../scheduler/DriverEndpoint.md#logUrlHandler)
* [HistoryAppStatusStore](../history-server/HistoryAppStatusStore.md#logUrlHandler)

## <span id="applyPattern"> 应用模式 { #applying-pattern }

```scala
applyPattern(
  logUrls: Map[String, String],
  attributes: Map[String, String]): Map[String, String]
```

如果定义了 [logUrlPattern](#logUrlPattern)，`applyPattern` 会执行 [doApplyPattern](#doApplyPattern)；否则直接返回给定的 `logUrls`。

以下情况会使用 `applyPattern`：

* 请求 `DriverEndpoint` 处理 [RegisterExecutor](../scheduler/DriverEndpoint.md#RegisterExecutor) 消息（并创建 [ExecutorData](../scheduler/ExecutorData.md)）时
* 调用 `HistoryAppStatusStore` 的 [replaceLogUrls](../history-server/HistoryAppStatusStore.md#replaceLogUrls) 时

### <span id="doApplyPattern"> doApplyPattern { #doapplypattern }

```scala
doApplyPattern(
  logUrls: Map[String, String],
  attributes: Map[String, String],
  urlPattern: String): Map[String, String]
```

`doApplyPattern`……FIXME

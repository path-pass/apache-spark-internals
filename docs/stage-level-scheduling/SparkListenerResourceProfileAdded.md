---
tags:
  - DeveloperApi
---

# SparkListenerResourceProfileAdded { #sparklistenerresourceprofileadded }

`SparkListenerResourceProfileAdded` 是一种 [SparkListenerEvent](../SparkListenerEvent.md)。

可以使用以下 Spark 监听器拦截 `SparkListenerResourceProfileAdded`：

* `SparkFirehoseListener`
* [SparkListenerInterface](../SparkListenerInterface.md#onResourceProfileAdded)
* [SparkListener](../SparkListener.md#onResourceProfileAdded)

[AppStatusListener](../status/AppStatusListener.md#onResourceProfileAdded) 会记录 `SparkListenerResourceProfileAdded`，用于[状态报告和监控](../status/index.md)。

## 创建实例 { #creating-instance }

创建 `SparkListenerResourceProfileAdded` 需要以下参数：

* <span id="resourceProfile"> ResourceProfile

以下情况会创建 `SparkListenerResourceProfileAdded`：

* 请求 `ResourceProfileManager` [注册新的 ResourceProfile](ResourceProfileManager.md#addResourceProfile) 时
* 调用 `JsonProtocol`（[Spark 历史服务器](../history-server/index.md)）的 [resourceProfileAddedFromJson](../history-server/JsonProtocol.md#resourceProfileAddedFromJson) 时

## Spark 历史服务器 { #spark-history-server }

[Spark 历史服务器](../history-server/index.md) 通过 [EventLoggingListener](../history-server/EventLoggingListener.md#onResourceProfileAdded) 记录 `SparkListenerResourceProfileAdded`。

[JsonProtocol](../history-server/JsonProtocol.md) 使用 [resourceProfileAddedFromJson](../history-server/JsonProtocol.md#resourceProfileAddedFromJson) 将 JSON 转换为 `SparkListenerResourceProfileAdded`，使用 [resourceProfileAddedToJson](../history-server/JsonProtocol.md#resourceProfileAddedToJson) 将该事件转换为 JSON。

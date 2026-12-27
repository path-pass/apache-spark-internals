# JsonProtocol 工具 { #jsonprotocol-utility }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`JsonProtocol` 是一个工具，用于把 [SparkListenerEvent](../SparkListenerEvent.md) [转换为 JSON 格式](#sparkEventToJson)，以及[从 JSON 格式转换回来](#sparkEventFromJson)。

## <span id="mapper"> ObjectMapper { #objectmapper }

`JsonProtocol` 使用 Jackson Databind 的 [ObjectMapper]({{ jackson.api }}/com/fasterxml/jackson/databind/ObjectMapper.html) 实现 Spark 事件与 JSON 之间的双向转换。

## <span id="sparkEventToJson"> 把 Spark 事件转换为 JSON { #converting-spark-event-to-json }

```scala
sparkEventToJson(
  event: SparkListenerEvent): JValue
```

`sparkEventToJson` 把给定的 [SparkListenerEvent](../SparkListenerEvent.md) 转换为 JSON 格式。

在 Spark 4.2.0 中，该方法已由 `sparkEventToJsonString` 取代。[EventLoggingListener](EventLoggingListener.md) [初始化事件日志](EventLoggingListener.md#initEventLog)和[记录事件](EventLoggingListener.md#logEvent)时使用 `sparkEventToJsonString`。

## <span id="sparkEventFromJson"> 把 JSON 转换为 Spark 事件 { #converting-json-to-spark-event }

```scala
sparkEventFromJson(
  json: JValue): SparkListenerEvent
```

`sparkEventFromJson` 把 JSON 编码的事件转换为 [SparkListenerEvent](../SparkListenerEvent.md)。

Spark 4.2.0 提供分别接受 `String` 和 `JsonNode` 的两个重载方法。

以下情况会使用 `sparkEventFromJson`（参数为 `String`）：

* 调用 `ReplayListenerBus` 的 [replay](ReplayListenerBus.md#replay) 时
* 压实（compaction）滚动事件日志，由 `EventFilter` 逐行过滤事件时

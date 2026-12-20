# JsonProtocol 工具 { #jsonprotocol-utility }

`JsonProtocol` 是一个工具，用于把 [SparkListenerEvent](../SparkListenerEvent.md) [转换为 JSON 格式](#sparkEventToJson)，以及[从 JSON 格式转换回来](#sparkEventFromJson)。

## <span id="mapper"> ObjectMapper { #objectmapper }

`JsonProtocol` 使用 Jackson Databind 的 [ObjectMapper]({{ jackson.api }}/com/fasterxml/jackson/databind/ObjectMapper.html) 实现 Spark 事件与 JSON 之间的双向转换。

## <span id="sparkEventToJson"> 把 Spark 事件转换为 JSON { #converting-spark-event-to-json }

```scala
sparkEventToJson(
  event: SparkListenerEvent): JValue
```

`sparkEventToJson` 把给定的 [SparkListenerEvent](../SparkListenerEvent.md) 转换为 JSON 格式。

以下情况会使用 `sparkEventToJson`：……FIXME

## <span id="sparkEventFromJson"> 把 JSON 转换为 Spark 事件 { #converting-json-to-spark-event }

```scala
sparkEventFromJson(
  json: JValue): SparkListenerEvent
```

`sparkEventFromJson` 把 JSON 编码的事件转换为 [SparkListenerEvent](../SparkListenerEvent.md)。

以下情况会使用 `sparkEventFromJson`：……FIXME

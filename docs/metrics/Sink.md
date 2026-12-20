# Sink { #sink }

`Sink` 是 *指标 sink* 的[契约](#contract)。

<span id="contract"></span>

```scala
package org.apache.spark.metrics.sink

trait Sink {
  def start(): Unit
  def stop(): Unit
  def report(): Unit
}
```

!!! note

    `Sink` 是一个 `private[spark]` 契约。

**Sink 契约**

| 方法 | 说明 |
|---|---|
| `start` | <span id="start"></span> 以下情况会使用：……FIXME |
| `stop` | <span id="stop"></span> 以下情况会使用：……FIXME |
| `report` | <span id="report"></span> 以下情况会使用：……FIXME |

<span id="implementations"></span>

**Sinks**

| Sink | 说明 |
|---|---|
| `ConsoleSink` | <span id="ConsoleSink"></span> |
| `CsvSink` | <span id="CsvSink"></span> |
| `GraphiteSink` | <span id="GraphiteSink"></span> |
| `JmxSink` | <span id="JmxSink"></span> |
| [MetricsServlet](MetricsServlet.md) | <span id="MetricsServlet"></span> |
| `Slf4jSink` | <span id="Slf4jSink"></span> |
| `StatsdSink` | <span id="StatsdSink"></span> |

!!! note

    Spark 2.3 中所有已知的 [Sink](#implementations) 都在 Scala 包 `org.apache.spark.metrics.sink` 中。

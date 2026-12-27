# Sink { #sink }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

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
| `start` | <span id="start"></span> [启动 MetricsSystem](MetricsSystem.md#start) 时使用 |
| `stop` | <span id="stop"></span> [停止 MetricsSystem](MetricsSystem.md#stop) 时使用 |
| `report` | <span id="report"></span> 请求 `MetricsSystem` [报告指标](MetricsSystem.md#report)时使用 |

以上方法只对 `MetricsSystem` 的 [sinks](MetricsSystem.md#sinks) 调用，不包括单独管理的 `MetricsServlet` 和 `PrometheusServlet`。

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

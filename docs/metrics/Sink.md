# Sink { #sink }

`Sink` 是 *指标 sink* 的<<contract, 契约>>。

[[contract]]
[source, scala]
----
package org.apache.spark.metrics.sink

trait Sink {
  def start(): Unit
  def stop(): Unit
  def report(): Unit
}
----

NOTE: `Sink` 是一个 `private[spark]` 契约。

.Sink 契约
[cols="1,2",options="header",width="100%"]
|===
| 方法
| 说明

| `start`
| [[start]] 以下情况会使用：……FIXME

| `stop`
| [[stop]] 以下情况会使用：……FIXME

| `report`
| [[report]] 以下情况会使用：……FIXME
|===

[[implementations]]
.Sinks
[cols="1,2",options="header",width="100%"]
|===
| Sink
| 说明

| `ConsoleSink`
| [[ConsoleSink]]

| `CsvSink`
| [[CsvSink]]

| `GraphiteSink`
| [[GraphiteSink]]

| `JmxSink`
| [[JmxSink]]

| spark-metrics-MetricsServlet.md[MetricsServlet]
| [[MetricsServlet]]

| `Slf4jSink`
| [[Slf4jSink]]

| `StatsdSink`
| [[StatsdSink]]
|===

NOTE: Spark 2.3 中所有已知的 <<implementations, Sink>> 都在 Scala 包 `org.apache.spark.metrics.sink` 中。

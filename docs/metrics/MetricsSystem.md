# MetricsSystem { #metricssystem }

`MetricsSystem` 是 [Spark 子系统](index.md#metrics-systems)的指标[源](#sources)和 [sink](#sinks) 的[注册表](#registry)。

## 创建实例 { #creating-instance }

创建 `MetricsSystem` 需要以下参数：

* <span id="instance"> 实例名称
* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="securityMgr"> `SecurityManager`

创建过程中，`MetricsSystem` 会调用 [MetricsConfig](#metricsConfig) 的 [initialize](MetricsConfig.md#initialize)。

![创建 MetricsSystem](../images/spark-metrics-MetricsSystem.png)

`MetricsSystem` 由工具方法 [createMetricsSystem](#createMetricsSystem) 为各[指标系统](index.md#metrics-systems)创建。

## <span id="prometheusServlet"> PrometheusServlet { #prometheusservlet }

调用 `MetricsSystem` 的 [registerSinks](#registerSinks) 时，如果[实例](#instance)带有 `sink.prometheusServlet` 配置，`MetricsSystem` 会创建一个 [PrometheusServlet](PrometheusServlet.md)。

从 `MetricsSystem` 获取 [servlet 处理器](#getServletHandlers)时，`MetricsSystem` 会从 `PrometheusServlet` 获取 [URL 处理器](PrometheusServlet.md#getHandlers)（以便挂载到 web UI 上处理 HTTP 请求）。

## <span id="metricsServlet"> MetricsServlet { #metricsservlet }

!!! note
    待审校

[MetricsServlet JSON 指标 sink](MetricsServlet.md)，只对带 web UI 的<<metrics-instances, 指标实例>>（即 Spark 应用程序的 driver 和 Spark Standalone 的 `Master`）可用。

`MetricsSystem` 最多只能有一个 `MetricsServlet` JSON 指标 sink（[默认会注册](MetricsConfig.md#setDefaultProperties)）。

在 MetricsSystem 注册 <<registerSinks, sink>>（并找到 sink 名为 `servlet` 的配置项）时初始化。

从 MetricsSystem 获取 <<getServletHandlers, JSON servlet 处理器>>时使用。

## <span id="createMetricsSystem"> 创建 MetricsSystem { #creating-metricssystem }

```scala
createMetricsSystem(
  instance: String
  conf: SparkConf
  securityMgr: SecurityManager): MetricsSystem
```

`createMetricsSystem` 用给定的参数创建一个新的 `MetricsSystem`。

`createMetricsSystem` 用于创建各[指标系统](index.md#metrics-systems)。

## <span id="StaticSources"><span id="allSources"> Spark SQL 的指标源 { #metrics-sources-for-spark-sql }

* `CodegenMetrics`
* `HiveCatalogMetrics`

## <span id="registerSource"> 注册指标源 { #registering-metrics-source }

```scala
registerSource(
  source: Source): Unit
```

`registerSource` 把 `source` 添加到内部注册表 [sources](#sources) 中。

`registerSource` 为该指标源[创建标识符](#buildRegistryName)，并把它注册到 [MetricRegistry](#registry)。

`registerSource` 以给定的名称注册该指标源。

重复注册同一个名称时，`registerSource` 会记录如下 INFO 日志：

```text
Metrics already registered
```

## <span id="buildRegistryName"> 构建指标源标识符 { #building-metrics-source-identifier }

```scala
buildRegistryName(
  source: Source): String
```

`buildRegistryName` 使用 Spark 属性 spark-metrics-properties.md#spark.metrics.namespace[spark.metrics.namespace] 和 executor:Executor.md#spark.executor.id[spark.executor.id]，区分 Spark 应用程序的 driver、executor 与 Spark 框架的其他组件。

（仅当 <<instance, instance>> 为 `driver` 或 `executor` 时）`buildRegistryName` 构建的指标源名称由 spark-metrics-properties.md#spark.metrics.namespace[spark.metrics.namespace]、executor:Executor.md#spark.executor.id[spark.executor.id] 和 `source` 的名称组成。

FIXME 补全其他组件的情况。

请求 `MetricsSystem` [注册](#registerSource)或[移除](#removeSource)指标源时，会使用 `buildRegistryName`。

## <span id="registerSources"> 为 Spark 实例注册指标源 { #registering-metrics-sources-for-spark-instance }

```scala
registerSources(): Unit
```

`registerSources` 查找<<instance, 指标实例>>的 <<metricsConfig, metricsConfig>> 配置。

NOTE: `instance` 在<<creating-instance, 创建>> MetricsSystem 时定义。

`registerSources` 查找该子系统所有 spark-metrics-Source.md[指标源]的配置（即以 `source.` 为前缀的配置）。

对每个指标源，`registerSources` 找到 `class` 属性并创建一个实例，最后<<registerSource, 注册它>>。

`registerSources` 失败时，日志中会出现如下 ERROR 消息，后面跟着异常信息。

```text
Source class [classPath] cannot be instantiated
```

调用 `MetricsSystem` 的 [start](#start) 时，会使用 `registerSources`。

## <span id="getServletHandlers"> Servlet 处理器 { #servlet-handlers }

```scala
getServletHandlers: Array[ServletContextHandler]
```

`getServletHandlers` 从 [metricsServlet](#metricsServlet)（如已定义）和 [prometheusServlet](#prometheusServlet)（如已定义）获取 URL 处理器。

`getServletHandlers` 要求 `MetricsSystem` 正在[运行](#running)，否则抛出 `IllegalArgumentException`：

```text
Can only call getServletHandlers on a running MetricsSystem
```

以下情况会使用 `getServletHandlers`：

* [创建](../SparkContext-creating-instance-internals.md#attach-handlers) `SparkContext`（并把 URL 处理器挂载到 web UI）时
* 调用 `Master`（[Spark Standalone]({{ book.spark_standalone }}/Master#onStart)）的 `onStart` 时
* 调用 `Worker`（[Spark Standalone]({{ book.spark_standalone }}/Worker#onStart)）的 `onStart` 时

## <span id="registerSinks"> 注册指标 sink { #registering-metrics-sinks }

```scala
registerSinks(): Unit
```

`registerSinks` 从 <<metricsConfig, MetricsConfig>> 获取 <<instance, instance>> 的 spark-metrics-MetricsConfig.md#getInstance[配置]。

`registerSinks` 从 <<metricsConfig, MetricsConfig>> 获取所有指标 sink 的 spark-metrics-MetricsConfig.md#subProperties[配置]（即匹配正则表达式 `^sink\\.(.+)\\.(.+)` 的配置项）。

对每个指标 sink 配置，`registerSinks` 取出 `class` 属性，（如已定义）用一个接收该配置、<<registry, MetricRegistry>> 和 <<securityMgr, SecurityManager>> 的构造器创建该指标 sink 的实例。

对于唯一的 *servlet* 指标 sink，`registerSinks` 把它转换为 spark-metrics-MetricsServlet.md[MetricsServlet]，并设置内部字段 <<metricsServlet, metricsServlet>>。

对于其他所有指标 sink，`registerSinks` 把 sink 添加到内部注册表 <<sinks, sinks>> 中。

出现 `Exception` 时，`registerSinks` 会记录如下 ERROR 日志：

```text
Sink class [classPath] cannot be instantiated
```

调用 `MetricsSystem` 的 [start](#start) 时，会使用 `registerSinks`。

## <span id="stop"> 停止 { #stopping }

```scala
stop(): Unit
```

`stop`……FIXME

## <span id="report"> 上报指标 { #reporting-metrics }

```scala
report(): Unit
```

`report` 只是请求已注册的[指标 sink](#sinks) [上报指标](Sink.md#report)。

## <span id="start"> 启动 { #starting }

```scala
start(): Unit
```

`start` 打开 <<running, running>> 标志。

NOTE: `start` 只能调用一次，多次调用会<<start-IllegalArgumentException, 抛出>> `IllegalArgumentException`。

`start` <<registerSource, 注册>> Spark SQL 的<<StaticSources, “静态”指标源>>，即 `CodegenMetrics` 和 `HiveCatalogMetrics`。

然后，`start` 为 <<instance, Spark 实例>>注册配置好的指标<<registerSources, 源>>和 <<registerSinks, sink>>。

最后，`start` 调用已注册的<<sinks, 指标 sink>> 的 spark-metrics-Sink.md#start[start]。

[[start-IllegalArgumentException]]
<<running, running>> 标志已打开时，`start` 抛出 `IllegalArgumentException`。

```text
requirement failed: Attempting to start a MetricsSystem that is already running
```

## 日志 { #logging }

为 `org.apache.spark.metrics.MetricsSystem` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.metrics.MetricsSystem=ALL
```

参见[日志](../spark-logging.md)。

## 内部注册表 { #internal-registries }

### <span id="registry"> MetricRegistry { #metricregistry }

与 Dropwizard Metrics 的 [MetricRegistry]({{ codahale.api }}/com/codahale/metrics/MetricRegistry.html) 的集成点

以下情况会使用：

* 请求 MetricsSystem [注册](#registerSource)或[移除](#removeSource)指标源时
* 请求 MetricsSystem [启动](#start)（进而[注册指标 sink](#registerSinks)）时

### <span id="metricsConfig"> MetricsConfig { #metricsconfig }

[MetricsConfig](MetricsConfig.md)

在<<creating-instance, 创建>> MetricsSystem 时初始化。

在 MetricsSystem 注册 <<registerSinks, sink>> 和<<registerSources, 源>>时使用。

### <span id="running"> running 标志 { #running-flag }

表示 `MetricsSystem` 是否已[启动](#start)：`true` 表示已启动，`false` 表示未启动

默认值：`false`

### <span id="sinks"> sinks { #sinks }

[指标 sink](Sink.md)

在 MetricsSystem <<registerSinks, 注册新的指标 sink>>并<<start, 最终启动它们>>时使用。

### <span id="sources"> sources { #sources }

[指标源](Source.md)

在 MetricsSystem <<registerSource, 注册新的指标源>>时使用。

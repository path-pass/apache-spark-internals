# PrometheusServlet { #prometheusservlet }

`PrometheusServlet` 是一种[指标 sink](Sink.md)，自带一个 [ServletContextHandler](#getHandlers)，以 [Prometheus](https://prometheus.io/) 格式提供[指标快照](#getMetricsSnapshot)。

## 创建实例 { #creating-instance }

创建 `PrometheusServlet` 需要以下参数：

* <span id="property"> `Properties`
* <span id="registry"> `MetricRegistry` ([Dropwizard Metrics]({{ codahale.api }}/com/codahale/metrics/MetricRegistry.html))

以下情况会创建 `PrometheusServlet`：

* 请求 `MetricsSystem` [注册指标 sink](#registerSinks)（且带有 `sink.prometheusServlet` 配置）时

## <span id="ServletContextHandler"> ServletContextHandler { #servletcontexthandler }

`PrometheusServlet` 创建一个 `ServletContextHandler`，注册在由 `path` [属性](#property)配置的路径上。

该 `ServletContextHandler` 处理内容类型 `text/plain`。

执行时，该 `ServletContextHandler` 返回一份[指标快照](#getMetricsSnapshot)。

### <span id="getMetricsSnapshot"> 指标快照 { #metrics-snapshot }

```scala
getMetricsSnapshot(
  request: HttpServletRequest): String
```

`getMetricsSnapshot`……FIXME

## <span id="getHandlers"> getHandlers { #gethandlers }

```scala
getHandlers(
  conf: SparkConf): Array[ServletContextHandler]
```

`getHandlers` 返回 [ServletContextHandler](#ServletContextHandler)。

以下情况会使用 `getHandlers`：

* 从 `MetricsSystem` 获取 [servlet 处理器](MetricsSystem.md#getServletHandlers)时

# PrometheusResource { #prometheusresource }

!!! note "中文版补充"

    本页中英文原版标为 FIXME 的内容，由中文版根据 Spark 4.2.0 源码补写。

## <span id="getServletHandler"> getServletHandler { #getservlethandler }

```scala
getServletHandler(
  uiRoot: UIRoot): ServletContextHandler
```

`getServletHandler` 创建一个处理 `/metrics` 路径的 `ServletContextHandler`（Jetty），并在其中注册 Jersey 的 `ServletContainer`，由它加载 `org.apache.spark.status.api.v1` 包中的 REST 资源，包括 `PrometheusResource`。

以下情况会使用 `getServletHandler`：

* 调用 `SparkUI` 的 [initialize](SparkUI.md#initialize) 时

## 端点 { #endpoint }

`PrometheusResource` 以 Prometheus 的文本格式报告各个 executor 的指标，地址为 `/metrics/executors/prometheus`。

响应的第一行是 `spark_info`，带有 `version` 和 `revision` 标签。

之后是各个活跃 executor 的指标。指标名以 `metrics_executor_` 为前缀，并带有 `application_id`、`application_name` 和 `executor_id` 标签。

只有启用了配置属性 `spark.ui.prometheus.enabled`（默认值：`true`），并且是正在运行的应用程序时，才提供该端点。

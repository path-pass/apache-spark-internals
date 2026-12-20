# Web UI 配置属性 { #web-ui-configuration-properties }

## <span id="CUSTOM_EXECUTOR_LOG_URL"><span id="spark.ui.custom.executor.log.url"> spark.ui.custom.executor.log.url { #sparkuicustomexecutorlogurl }

指定自定义的 Spark executor 日志 URL，以支持外部日志服务，而不是在 Spark UI 中使用集群管理器的应用程序日志 URL。Spark 会通过模式支持一些路径变量，具体模式因集群管理器而异。请查阅所用集群管理器的文档，了解支持哪些模式（如果有的话）。该配置会替换事件日志中原有的日志 URL，通过 Spark 历史服务器访问该应用程序时也同样生效。新的日志 URL 必须是永久性的，否则 executor 日志 URL 可能成为死链。

以下情况会使用：

* 创建 `DriverEndpoint`（并初始化 [ExecutorLogUrlHandler](../scheduler/DriverEndpoint.md#logUrlHandler)）时

## <span id="spark.ui.enabled"> spark.ui.enabled { #sparkuienabled }

控制是否为 Spark 应用程序启动 Web UI

默认值：`true`

## <span id="spark.ui.port"><span id="UI_PORT"> spark.ui.port { #sparkuiport }

Spark 应用程序的 [Web UI](index.md) 绑定的端口

默认值：`4040`

如果多个 `SparkContext`（作为不同的 Spark 应用程序）尝试在同一主机上运行，它们会从 `spark.ui.port` 指定的端口开始，依次尝试绑定后续端口，直到达到 `spark.port.maxRetries` 指定的最大重试次数。

以下情况会使用：

* 使用工具 `SparkUI` [获取 UI 端口](SparkUI.md#getUIPort)时

## <span id="spark.ui.prometheus.enabled"><span id="UI_PROMETHEUS_ENABLED"> spark.ui.prometheus.enabled { #sparkuiprometheusenabled }

**（内部）** 控制是否在 `/metrics/executors/prometheus` 暴露 executor 指标

默认值：`false`

以下情况会使用：

* 调用 `SparkUI` 的 [initialize](SparkUI.md#initialize) 时

## 待审校 { #review-me }

<span id="properties"></span>

**Web UI 配置属性**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">默认值</th>
<th markdown="span">描述</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark.ui.allowFramingFrom"></span> `spark.ui.allowFramingFrom`

</td>
<td markdown="block">

</td>
<td markdown="block">

定义响应头 `X-Frame-Options` 中 `ALLOW-FROM` 使用的 URL（参见 <http://tools.ietf.org/html/rfc7034>）。

仅在请求 `JettyUtils` [创建 HttpServlet](JettyUtils.md#createServlet) 时使用。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark.ui.consoleProgress.update.interval"></span> `spark.ui.consoleProgress.update.interval`

</td>
<td markdown="block">

`200` (ms)

</td>
<td markdown="block">

更新间隔，即多久显示一次进度。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark.ui.killEnabled"></span> `spark.ui.killEnabled`

</td>
<td markdown="block">

`true`

</td>
<td markdown="block">

控制是否允许从 Web UI 杀死作业和阶段（`true` 为允许，`false` 为不允许）。

仅在调用 `SparkUI` 的 [initialize](SparkUI.md#initialize_1)（并为 URI `/jobs/job/kill` 和 `/stages/stage/kill` 注册重定向处理器）时使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark.ui.retainedDeadExecutors"></span> `spark.ui.retainedDeadExecutors`

</td>
<td markdown="block">

`100`

</td>
<td markdown="block">

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark.ui.timeline.executors.maximum"></span> `spark.ui.timeline.executors.maximum`

</td>
<td markdown="block">

`1000`

</td>
<td markdown="block">

注册表 executorEvents 中的最大条目数。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark.ui.timeline.tasks.maximum"></span> `spark.ui.timeline.tasks.maximum`

</td>
<td markdown="block">

`1000`

</td>
<td markdown="block">

</td>
</tr>
</table>

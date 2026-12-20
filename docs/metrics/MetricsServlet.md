# MetricsServlet JSON 指标 sink { #metricsservlet-json-metrics-sink }

`MetricsServlet` 是一种[指标 sink](Sink.md)，以 [JSON](#mapper) 格式提供[指标快照](#getMetricsSnapshot)。

`MetricsServlet` 是一种[“特殊”的 sink](MetricsSystem.md#metricsServlet)，因为它只对带 web UI 的指标实例可用：

* Spark 应用程序的 driver
* Spark Standalone 的 `Master` 和 `Worker`

默认可以通过 URI [/metrics/json](#path) 访问 `MetricsServlet` 提供的指标。完整的 URL 取决于指标实例，例如运行中的 Spark 应用程序是 <http://localhost:4040/metrics/json/>。

```text
$ http http://localhost:4040/metrics/json/
HTTP/1.1 200 OK
Cache-Control: no-cache, no-store, must-revalidate
Content-Length: 5005
Content-Type: text/json;charset=utf-8
Date: Mon, 11 Jun 2018 06:29:03 GMT
Server: Jetty(9.3.z-SNAPSHOT)
X-Content-Type-Options: nosniff
X-Frame-Options: SAMEORIGIN
X-XSS-Protection: 1; mode=block

{
    "counters": {
        "local-1528698499919.driver.HiveExternalCatalog.fileCacheHits": {
            "count": 0
        },
        "local-1528698499919.driver.HiveExternalCatalog.filesDiscovered": {
            "count": 0
        },
        "local-1528698499919.driver.HiveExternalCatalog.hiveClientCalls": {
            "count": 0
        },
        "local-1528698499919.driver.HiveExternalCatalog.parallelListingJobCount": {
            "count": 0
        },
        "local-1528698499919.driver.HiveExternalCatalog.partitionsFetched": {
            "count": 0
        },
        "local-1528698499919.driver.LiveListenerBus.numEventsPosted": {
            "count": 7
        },
        "local-1528698499919.driver.LiveListenerBus.queue.appStatus.numDroppedEvents": {
            "count": 0
        },
        "local-1528698499919.driver.LiveListenerBus.queue.executorManagement.numDroppedEvents": {
            "count": 0
        }
    },
    ...
```

仅在[启动](MetricsSystem.md#start) `MetricsSystem` 并请求它[注册指标 sink](MetricsSystem.md#registerSinks)时，才会[创建](#creating-instance) `MetricsServlet`。

可以用（[指标配置](MetricsConfig.md)中）以 *sink.servlet* 为前缀的配置属性配置 `MetricsServlet`。不过这不是必需的，因为 `MetricsConfig` 会[确保](MetricsConfig.md#setDefaultProperties) `MetricsServlet` 始终有配置。

`MetricsServlet` 使用 Jackson 的通用数据绑定包 [jackson-databind](https://fasterxml.github.io/jackson-databind/) 中的 [ObjectMapper](#mapper)，并配合 [Dropwizard Metrics]({{ codahale.home }}) 库（即注册一个 Coda Hale `MetricsModule`）。

<span id="properties"></span>

**MetricsServlet 的配置属性**

| 名称 | 默认值 | 说明 |
|---|---|---|
| `path` | `/metrics/json/` | <span id="path"></span> 要绑定的 URI 路径前缀 |
| `sample` | `false` | <span id="sample"></span> 是否显示直方图的全部样本 |

<span id="internal-registries"></span>

**MetricsServlet 的内部属性（例如注册表、计数器和标志）**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

`mapper`

</td>
<td markdown="block">

<span id="mapper"></span> Jackson 的 [com.fasterxml.jackson.databind.ObjectMapper](https://fasterxml.github.io/jackson-databind/javadoc/2.6/com/fasterxml/jackson/databind/ObjectMapper.html)。原文说明：

_"provides functionality for reading and writing JSON, either to and from basic POJOs (Plain Old Java Objects), or to and from a general-purpose JSON Tree Model (JsonNode), as well as related functionality for performing conversions."_

（“提供读写 JSON 的功能，既可以与基本 POJO（普通 Java 对象）互转，也可以与通用 JSON 树模型（JsonNode）互转，还提供执行转换的相关功能。”）

创建时，会请求 `mapper` 注册一个 Coda Hale [com.codahale.metrics.json.MetricsModule]({{ codahale.api }}/com/codahale/metrics/json/MetricsModule.html)。

仅在调用 `MetricsServlet` 的 [getMetricsSnapshot](#getMetricsSnapshot) 时使用。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`servletPath`

</td>
<td markdown="block">

<span id="servletPath"></span> 配置属性 [path](#path) 的值

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`servletShowSample`

</td>
<td markdown="block">

<span id="servletShowSample"></span> 控制是否显示样本的标志（`true` 显示，`false` 不显示）。

`servletShowSample` 取配置属性 [sample](#sample) 的值（如已定义），否则为 `false`。

请求 [ObjectMapper](#mapper) 注册 Coda Hale [com.codahale.metrics.json.MetricsModule]({{ codahale.api }}/com/codahale/metrics/json/MetricsModule.html) 时使用。

</td>
</tr>
</table>

## 创建实例 { #creating-instance }

创建 `MetricsServlet` 需要以下参数：

* <span id="property"></span> 配置属性（Java `Properties`）
* <span id="registry"></span> `MetricRegistry` ([Dropwizard Metrics]({{ codahale.api }}/com/codahale/metrics/MetricRegistry.html)
* <span id="securityMgr"></span> `SecurityManager`

`MetricsServlet` 会初始化[内部注册表和计数器](#internal-registries)。

## 获取指标快照：`getMetricsSnapshot` 方法 { #getMetricsSnapshot }

```scala
getMetricsSnapshot(request: HttpServletRequest): String
```

`getMetricsSnapshot` 只是请求 [Jackson ObjectMapper](#mapper)（使用 [ObjectMapper.writeValueAsString](https://fasterxml.github.io/jackson-databind/javadoc/2.6/com/fasterxml/jackson/databind/ObjectMapper.html#writeValueAsString-java.lang.Object-)）把 [MetricRegistry](#registry) 序列化为 JSON 字符串。

!!! note

    仅在调用 `MetricsServlet` 的 [getHandlers](#getHandlers) 时使用 `getMetricsSnapshot`。

## 获取 JSON Servlet 处理器：`getHandlers` 方法 { #getHandlers }

```scala
getHandlers(conf: SparkConf): Array[ServletContextHandler]
```

`getHandlers` 只返回一个（放在集合中的）`ServletContextHandler`，它对 URI 路径 [servletPath](#servletPath) 上的每个请求都以 JSON 格式返回[指标快照](#getMetricsSnapshot)。

!!! note

    仅在从 `MetricsSystem` 获取[指标 ServletContextHandler](MetricsSystem.md#getServletHandlers) 时使用 `getHandlers`。

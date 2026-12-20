# Spark 指标 { #spark-metrics }

**Spark 指标** 提供 [Spark 子系统](MetricsSystem.md#subsystems)（*指标实例*，例如 Spark 应用程序的 driver 或 Spark Standalone 集群的 master）的执行指标。

Spark 指标使用 Java 库 [Dropwizard Metrics]({{ codahale.home }}) 作为指标基础设施。

> **Metrics** is a Java library which gives you unparalleled insight into what your code does in production.
>
> **Metrics** provides a powerful toolkit of ways to measure the behavior of critical components *in your production environment*.
>
> （Metrics 是一个 Java 库，能让你前所未有地深入了解代码在生产环境中的行为。Metrics 提供一套强大的工具，用于度量生产环境中关键组件的行为。）

## 指标系统 { #metrics-systems }

### applicationMaster { #applicationmaster }

调用 `ApplicationMaster`（Hadoop YARN）的 `createAllocator` 时注册

### applications { #applications }

创建 `Master`（Spark Standalone）时注册

### driver { #driver }

为 driver 创建 `SparkEnv` 时注册

![为 driver 创建 MetricsSystem](../images/spark-metrics-MetricsSystem-driver.png)

### executor { #executor }

为 executor 创建 `SparkEnv` 时注册

### master { #master }

创建 `Master`（Spark Standalone）时注册

### mesos_cluster { #mesos_cluster }

创建 `MesosClusterScheduler`（Apache Mesos）时注册

### shuffleService { #shuffleservice }

创建 `ExternalShuffleService` 时注册

### worker { #worker }

创建 `Worker`（Spark Standalone）时注册

## <span id="MetricsSystem"> MetricsSystem { #metricssystem }

Spark 指标使用 [MetricsSystem](MetricsSystem.md)。

`MetricsSystem` 使用 Dropwizard Metrics 的 [MetricRegistry](MetricsSystem.md#registry)，它是 Spark 与该指标库之间的集成点。

Spark 子系统可以通过属性 [SparkEnv.metricsSystem](../SparkEnv.md#metricsSystem) 访问 `MetricsSystem`。

```text
val metricsSystem = SparkEnv.get.metricsSystem
```

## <span id="MetricsConfig"> MetricsConfig { #metricsconfig }

`MetricsConfig` 是 [MetricsSystem](MetricsSystem.md) 的配置（即指标 spark-metrics-Source.md[源]和 spark-metrics-Sink.md[sink]）。

*metrics.properties* 是默认的指标配置文件，通过配置属性 spark-metrics-properties.md#spark.metrics.conf[spark.metrics.conf] 配置。加载该文件时，Spark 优先使用指定路径，其次使用 Spark 的 CLASSPATH。

`MetricsConfig` 也接受以 ``spark.metrics.conf.`` 为前缀的配置属性所给出的指标配置。

Spark 自带文件 `conf/metrics.properties.template`，它是指标配置的模板。

## <span id="MetricsServlet"> 指标 sink MetricsServlet { #metricsservlet-metrics-sink }

指标 sink 中有一个 spark-metrics-MetricsServlet.md[MetricsServlet]，在 spark-metrics-MetricsConfig.md[指标配置]中配置了指标 sink *sink.servlet* 时使用。

CAUTION: FIXME 说明配置文件和属性

## <span id="JmxSink"> 指标 sink JmxSink { #jmxsink-metrics-sink }

在 spark-metrics-MetricsConfig.md[指标配置]中启用 `org.apache.spark.metrics.sink.JmxSink`。

然后就可以用 `jconsole` 通过 JMX 访问 Spark 指标。

```text
*.sink.jmx.class=org.apache.spark.metrics.sink.JmxSink
```

![spark-shell 中的 jconsole 和 JmxSink](../images/spark-metrics-jconsole.png)

## JSON URI 路径 { #json-uri-path }

（在 Spark 应用程序的默认设置下）可以通过 http://localhost:4040/metrics/json 访问指标系统。

```text
$ http --follow http://localhost:4040/metrics/json
HTTP/1.1 200 OK
Cache-Control: no-cache, no-store, must-revalidate
Content-Length: 2200
Content-Type: text/json;charset=utf-8
Date: Sat, 25 Feb 2017 14:14:16 GMT
Server: Jetty(9.2.z-SNAPSHOT)
X-Frame-Options: SAMEORIGIN

{
    "counters": {
        "app-20170225151406-0000.driver.HiveExternalCatalog.fileCacheHits": {
            "count": 0
        },
        "app-20170225151406-0000.driver.HiveExternalCatalog.filesDiscovered": {
            "count": 0
        },
        "app-20170225151406-0000.driver.HiveExternalCatalog.hiveClientCalls": {
            "count": 2
        },
        "app-20170225151406-0000.driver.HiveExternalCatalog.parallelListingJobCount": {
            "count": 0
        },
        "app-20170225151406-0000.driver.HiveExternalCatalog.partitionsFetched": {
            "count": 0
        }
    },
    "gauges": {
    ...
    "timers": {
        "app-20170225151406-0000.driver.DAGScheduler.messageProcessingTime": {
            "count": 0,
            "duration_units": "milliseconds",
            "m15_rate": 0.0,
            "m1_rate": 0.0,
            "m5_rate": 0.0,
            "max": 0.0,
            "mean": 0.0,
            "mean_rate": 0.0,
            "min": 0.0,
            "p50": 0.0,
            "p75": 0.0,
            "p95": 0.0,
            "p98": 0.0,
            "p99": 0.0,
            "p999": 0.0,
            "rate_units": "calls/second",
            "stddev": 0.0
        }
    },
    "version": "3.0.0"
}
```

NOTE: 可以通过 Spark 子系统对应的“主”端口访问它的 `MetricsSystem`，例如 `driver` 用 `4040`，Spark Standalone 的 `master` 和 `applications` 用 `8080`。

NOTE: 必须带上末尾的斜杠（`/`）才能看到输出。

## Spark Standalone Master { #spark-standalone-master }

```text
$ http http://192.168.1.4:8080/metrics/master/json/path
HTTP/1.1 200 OK
Cache-Control: no-cache, no-store, must-revalidate
Content-Length: 207
Content-Type: text/json;charset=UTF-8
Server: Jetty(8.y.z-SNAPSHOT)
X-Frame-Options: SAMEORIGIN

{
    "counters": {},
    "gauges": {
        "master.aliveWorkers": {
            "value": 0
        },
        "master.apps": {
            "value": 0
        },
        "master.waitingApps": {
            "value": 0
        },
        "master.workers": {
            "value": 0
        }
    },
    "histograms": {},
    "meters": {},
    "timers": {},
    "version": "3.0.0"
}
```

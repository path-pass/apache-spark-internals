# 配置属性 { #configuration-properties }

## <span id="spark.metrics.appStatusSource.enabled"><span id="METRICS_APP_STATUS_SOURCE_ENABLED"> spark.metrics.appStatusSource.enabled { #sparkmetricsappstatussourceenabled }

控制是否启用反映运行中 Spark 应用程序状态的 Dropwizard/Codahale 指标

默认值：`false`

以下情况会使用：

* 使用工具 `AppStatusSource` [创建 AppStatusSource](../status/AppStatusSource.md#createSource) 时

## <span id="spark.metrics.conf"> spark.metrics.conf { #sparkmetricsconf }

指标配置文件

默认值：`metrics.properties`

## <span id="spark.metrics.executorMetricsSource.enabled"><span id="METRICS_EXECUTORMETRICS_SOURCE_ENABLED"> spark.metrics.executorMetricsSource.enabled { #sparkmetricsexecutormetricssourceenabled }

控制是否向[指标系统](index.md)注册 [ExecutorMetricsSource](../executor/ExecutorMetricsSource.md)

默认值：`true`

以下情况会使用：

* [创建](../SparkContext-creating-instance-internals.md#_executorMetricsSource) `SparkContext` 时
* [创建](../executor/Executor.md#executorMetricsSource) `Executor` 时

## <span id="spark.metrics.namespace"> spark.metrics.namespace { #sparkmetricsnamespace }

指标上报的根命名空间

默认值：[Spark 应用程序 ID](../SparkConf.md#spark.app.id)（即配置属性 `spark.app.id`）

由于 Spark 应用程序的 ID 每次执行都会变化，可以指定自定义命名空间，让指标上报更方便。

从 `MetricsSystem` 获取[指标源标识符](MetricsSystem.md#buildRegistryName)（*指标命名空间*）时使用

## <span id="spark.metrics.staticSources.enabled"><span id="METRICS_STATIC_SOURCES_ENABLED"> spark.metrics.staticSources.enabled { #sparkmetricsstaticsourcesenabled }

控制是否启用静态指标源

默认值：`true`

以下情况会使用：

* [创建](../SparkContext-creating-instance-internals.md#metricsSystem) `SparkContext` 时
* 使用工具 `SparkEnv` [为 executor 创建 SparkEnv](../SparkEnv.md#create) 时

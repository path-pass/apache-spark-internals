= ShuffleMetricsSource

*ShuffleMetricsSource* 是 storage:BlockManager.md[] 用于 <<metrics, shuffle 指标>> 的 metrics:spark-metrics-Source.md[指标源]。

ShuffleMetricsSource 位于 Spark executor 上，executor:Executor.md#creating-instance-BlockManager-shuffleMetricsSource[仅在 Spark 应用程序以非本地（集群）模式运行时注册]。

.向 "executor" MetricsSystem 注册 ShuffleMetricsSource
image::ShuffleMetricsSource.png[align="center"]

== [[creating-instance]] 创建实例

创建 ShuffleMetricsSource 需要以下参数：

* <<sourceName, 源名称>>
* <<metricSet, MetricSet>>

从 BlockManager 获取 storage:BlockManager.md#shuffleMetricsSource[shuffle 指标源]时，会创建 ShuffleMetricsSource。

== [[sourceName]] 源名称

<<creating-instance, 创建>> ShuffleMetricsSource 时会传入一个名称，取以下值之一：

* **NettyBlockTransfer**：配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 关闭（`false`）时

* **ExternalShuffle**：配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 开启（`true`）时

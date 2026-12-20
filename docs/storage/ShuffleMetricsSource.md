# ShuffleMetricsSource

*ShuffleMetricsSource* 是 [BlockManager](BlockManager.md) 用于 shuffle 指标的[指标源](../metrics/Source.md)。

ShuffleMetricsSource 位于 Spark executor 上，[仅在 Spark 应用程序以非本地（集群）模式运行时注册](../executor/Executor.md#creating-instance-BlockManager-shuffleMetricsSource)。

**向 "executor" MetricsSystem 注册 ShuffleMetricsSource**

![](../images/storage/ShuffleMetricsSource.png)

## 创建实例 { #creating-instance }

创建 ShuffleMetricsSource 需要以下参数：

* [源名称](#sourceName)
* MetricSet

从 BlockManager 获取 [shuffle 指标源](BlockManager.md#shuffleMetricsSource)时，会创建 ShuffleMetricsSource。

## 源名称 { #sourceName }

[创建](#creating-instance) ShuffleMetricsSource 时会传入一个名称，取以下值之一：

* **NettyBlockTransfer**：配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 关闭（`false`）时

* **ExternalShuffle**：配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 开启（`true`）时

# Shuffle 系统 { #shuffle-system }

**Shuffle 系统（Shuffle System）** 是 Apache Spark 的核心服务之一，负责（数据的）shuffle 块。

其主要的核心抽象是 [ShuffleManager](ShuffleManager.md)，[SortShuffleManager](SortShuffleManager.md) 是默认且目前唯一已知的实现。

[spark.shuffle.manager](../configuration-properties.md#spark.shuffle.manager) 配置属性允许使用自定义的 [ShuffleManager](ShuffleManager.md)。

Shuffle 系统使用 shuffle [句柄（handle）](ShuffleHandle.md)、[读取器（reader）](ShuffleReader.md) 和 [写入器（writer）](ShuffleWriter.md)。

## 参考资料 { #resources }

* [Improving Apache Spark Downscaling](https://databricks.com/session_eu19/improving-apache-spark-downscaling),Christopher Crosbie（Google）、Ben Sidhom(Google)
* [Spark shuffle introduction](http://www.slideshare.net/colorant/spark-shuffle-introduction)，Raymond Liu（又名 _colorant_）

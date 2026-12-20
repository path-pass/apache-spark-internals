# 插件框架 { #plugin-framework }

**插件框架**（Plugin Framework）是一套 API，用于注册在 driver 和 executor 上执行的自定义扩展（_插件_）。

插件框架为 driver 和 executor 分别使用独立的 [PluginContainer](PluginContainer.md)，并通过配置属性 [spark.plugins](../configuration-properties.md#spark.plugins) 指定要注册的 [SparkPlugin](SparkPlugin.md)。

插件框架在 [Spark 2.4.4](https://issues.apache.org/jira/browse/SPARK-24918) 中引入（提供面向 executor 的 API），并在 [Spark 3.0.0](https://issues.apache.org/jira/browse/SPARK-29396) 中进一步扩展，增加了对 driver 的支持。

## 参考资料 { #resources }

* Apache Spark 官方文档中的 [Advanced Instrumentation](https://spark.apache.org/docs/latest/monitoring.html#advanced-instrumentation)
* [SPARK-29397 的提交](https://github.com/apache/spark/commit/d51d228048d519a9a666f48dc532625de13e7587)
* Madhukara Phatak 的 [Spark Plugin Framework in 3.0 - Part 1: Introduction](http://blog.madhukaraphatak.com/spark-plugin-part-1/)
* squito 的 [Spark Memory Monitor](https://github.com/squito/spark-memory)
* Luca Canali（CERN）的 [SparkPlugins](https://github.com/cerndb/SparkPlugins)

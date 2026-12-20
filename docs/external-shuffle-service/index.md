# 外部 Shuffle 服务 { #external-shuffle-service }

**外部 Shuffle 服务**（External Shuffle Service）是 Spark 的一项服务，在 [Executor](../executor/Executor.md) 之外运行，为 executor 提供 RDD 数据块和 shuffle 数据块。

[ExternalShuffleService](ExternalShuffleService.md) 可以作为[命令行应用程序](ExternalShuffleService.md#launch)启动，也可以作为 Spark 集群中 worker 节点的一部分自动启动（例如 [Spark Standalone]({{ book.spark_standalone }}/Worker)）。

在 Spark 应用程序中，通过配置属性 [spark.shuffle.service.enabled](configuration-properties.md#spark.shuffle.service.enabled) 启用外部 Shuffle 服务。

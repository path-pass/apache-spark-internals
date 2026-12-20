# 基于推送的 Shuffle { #push-based-shuffle }

**基于推送的 Shuffle**（Push-Based Shuffle）是 Apache Spark 3.2.0 的新功能（参见 [SPARK-30602](https://issues.apache.org/jira/browse/SPARK-30602)），用于提高 shuffle 效率。

基于推送的 shuffle 通过配置属性 [spark.shuffle.push.enabled](configuration-properties.md#spark.shuffle.push.enabled) 启用，并且[只能用于](Utils.md#isPushBasedShuffleEnabled)满足以下条件的 Spark 应用程序：提交到 YARN 集群管理器，启用了外部 shuffle 服务，关闭了 IO 加密，并且支持序列化对象的重定位。

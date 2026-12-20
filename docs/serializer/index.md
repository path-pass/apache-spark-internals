# 序列化系统 { #serialization-system }

**序列化系统** 是 Apache Spark 的核心组件，为任务闭包和数据块内容提供可插拔的序列化器。

序列化系统使用 [SerializerManager](SerializerManager.md)，根据配置属性 [spark.serializer](../configuration-properties.md#spark.serializer) 选择 [Serializer](Serializer.md)。

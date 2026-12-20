# ReliableCheckpointRDD { #reliablecheckpointrdd }

`ReliableCheckpointRDD` 是一种 [CheckpointRDD](CheckpointRDD.md)。

## 创建实例 { #creating-instance }

创建 ReliableCheckpointRDD 需要以下参数：

* [[sc]] SparkContext.md[]
* [[checkpointPath]] 检查点目录（位于兼容 Hadoop DFS 的文件系统上）
* <<_partitioner, Partitioner>>

以下情况会创建 ReliableCheckpointRDD：

* 使用 ReliableCheckpointRDD 的工具方法<<writeRDDToCheckpointDirectory, 创建实例>>时。

* 调用 SparkContext 的 SparkContext.md#checkpointFile[checkpointFile] 时

== [[checkpointPartitionerFileName]] 检查点分区器文件

ReliableCheckpointRDD 用 *_partitioner* 作为<<checkpointPath, 检查点目录>>中文件的名称，<<partitioner, Partitioner>> 会被序列化到这个文件中。

== [[partitioner]] Partitioner

创建 ReliableCheckpointRDD 时可以传入一个 rdd:Partitioner.md[Partitioner]。

从 ReliableCheckpointRDD（作为 RDD）rdd:RDD.md#partitioner[获取 Partitioner] 时，如果创建时传入了分区器，就返回该分区器，否则<<readCheckpointedPartitionerFile, 从给定的 RDD 检查点目录读取分区器（如果存在）>>。

== [[writeRDDToCheckpointDirectory]] 把 RDD 写入检查点目录

[source, scala]
----
writeRDDToCheckpointDirectory[T: ClassTag](
  originalRDD: RDD[T],
  checkpointDir: String,
  blockSize: Int = -1): ReliableCheckpointRDD[T]
----

writeRDDToCheckpointDirectory……FIXME

调用 ReliableRDDCheckpointData 的 rdd:ReliableRDDCheckpointData.md#doCheckpoint[doCheckpoint] 时，会使用 writeRDDToCheckpointDirectory。

== [[writePartitionerToCheckpointDir]] 把分区器写入检查点目录

[source,scala]
----
writePartitionerToCheckpointDir(
  sc: SparkContext,
  partitioner: Partitioner,
  checkpointDirPath: Path): Unit
----

writePartitionerToCheckpointDir 创建<<checkpointPartitionerFileName, 分区器文件>>，缓冲区大小取决于配置属性 configuration-properties.md#spark.buffer.size[spark.buffer.size]。

writePartitionerToCheckpointDir 从 core:SparkEnv.md#serializer[默认 Serializer] 获取一个新的 serializer:Serializer.md#newInstance[SerializerInstance]。

writePartitionerToCheckpointDir 请求该 SerializerInstance serializer:SerializerInstance.md#serializeStream[序列化输出流]，并 serializer:DeserializationStream.md#writeObject[写入]给定的 Partitioner。

最后，writePartitionerToCheckpointDir 会记录如下 DEBUG 日志：

[source,plaintext]
----
Written partitioner to [partitionerFilePath]
----

出现任何非致命异常时，writePartitionerToCheckpointDir 会记录如下 DEBUG 日志：

[source,plaintext]
----
Error writing partitioner [partitioner] to [checkpointDirPath]
----

请求 ReliableCheckpointRDD <<writeRDDToCheckpointDirectory, 把 RDD 写入检查点目录>>时，会使用 writePartitionerToCheckpointDir。

== [[readCheckpointedPartitionerFile]] 从检查点目录读取分区器

[source,scala]
----
readCheckpointedPartitionerFile(
  sc: SparkContext,
  checkpointDirPath: String): Option[Partitioner]
----

readCheckpointedPartitionerFile 打开<<checkpointPartitionerFileName, 分区器文件>>，缓冲区大小取决于配置属性 configuration-properties.md#spark.buffer.size[spark.buffer.size]。

readCheckpointedPartitionerFile 从 core:SparkEnv.md#serializer[默认 Serializer] 获取一个新的 serializer:Serializer.md#newInstance[SerializerInstance]。

readCheckpointedPartitionerFile 请求该 SerializerInstance serializer:SerializerInstance.md#deserializeStream[反序列化输入流]，并从分区器文件中 serializer:DeserializationStream.md#readObject[读取 Partitioner]。

readCheckpointedPartitionerFile 记录如下 DEBUG 日志，并返回该分区器。

[source,plaintext]
----
Read partitioner from [partitionerFilePath]
----

出现 FileNotFoundException 或任何非致命异常时，readCheckpointedPartitionerFile 会在日志中记录相应的消息，并返回 None。

从 ReliableCheckpointRDD 获取 <<partitioner, Partitioner>> 时，会使用 readCheckpointedPartitionerFile。

== [[logging]] 日志

为 `org.apache.spark.rdd.ReliableCheckpointRDD$` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

[source,plaintext]
----
log4j.logger.org.apache.spark.rdd.ReliableCheckpointRDD$=ALL
----

参见 spark-logging.md[日志]。

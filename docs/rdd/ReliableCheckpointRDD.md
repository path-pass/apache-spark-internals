# ReliableCheckpointRDD { #reliablecheckpointrdd }

`ReliableCheckpointRDD` 是一种 [CheckpointRDD](CheckpointRDD.md)。

## 创建实例 { #creating-instance }

创建 ReliableCheckpointRDD 需要以下参数：

* <span id="sc"></span> [SparkContext](../SparkContext.md)
* <span id="checkpointPath"></span> 检查点目录（位于兼容 Hadoop DFS 的文件系统上）
* Partitioner

以下情况会创建 ReliableCheckpointRDD：

* 使用 ReliableCheckpointRDD 的工具方法[创建实例](#writeRDDToCheckpointDirectory)时。

* 调用 SparkContext 的 [checkpointFile](../SparkContext.md) 时

## 检查点分区器文件 { #checkpointPartitionerFileName }

ReliableCheckpointRDD 用 *_partitioner* 作为[检查点目录](#checkpointPath)中文件的名称，[Partitioner](#partitioner) 会被序列化到这个文件中。

## Partitioner { #partitioner }

创建 ReliableCheckpointRDD 时可以传入一个 [Partitioner](Partitioner.md)。

从 ReliableCheckpointRDD（作为 RDD）[获取 Partitioner](RDD.md) 时，如果创建时传入了分区器，就返回该分区器，否则[从给定的 RDD 检查点目录读取分区器（如果存在）](#readCheckpointedPartitionerFile)。

## 把 RDD 写入检查点目录 { #writeRDDToCheckpointDirectory }

```scala
writeRDDToCheckpointDirectory[T: ClassTag](
  originalRDD: RDD[T],
  checkpointDir: String,
  blockSize: Int = -1): ReliableCheckpointRDD[T]
```

writeRDDToCheckpointDirectory……FIXME

调用 ReliableRDDCheckpointData 的 [doCheckpoint](ReliableRDDCheckpointData.md#doCheckpoint) 时，会使用 writeRDDToCheckpointDirectory。

## 把分区器写入检查点目录 { #writePartitionerToCheckpointDir }

```scala
writePartitionerToCheckpointDir(
  sc: SparkContext,
  partitioner: Partitioner,
  checkpointDirPath: Path): Unit
```

writePartitionerToCheckpointDir 创建[分区器文件](#checkpointPartitionerFileName)，缓冲区大小取决于配置属性 [spark.buffer.size](../configuration-properties.md)。

writePartitionerToCheckpointDir 从[默认 Serializer](../SparkEnv.md#serializer) 获取一个新的 [SerializerInstance](../serializer/Serializer.md#newInstance)。

writePartitionerToCheckpointDir 请求该 SerializerInstance [序列化输出流](../serializer/SerializerInstance.md#serializeStream)，并[写入](../serializer/SerializationStream.md#writeObject)给定的 Partitioner。

最后，writePartitionerToCheckpointDir 会记录如下 DEBUG 日志：

```text
Written partitioner to [partitionerFilePath]
```

出现任何非致命异常时，writePartitionerToCheckpointDir 会记录如下 DEBUG 日志：

```text
Error writing partitioner [partitioner] to [checkpointDirPath]
```

请求 ReliableCheckpointRDD [把 RDD 写入检查点目录](#writeRDDToCheckpointDirectory)时，会使用 writePartitionerToCheckpointDir。

## 从检查点目录读取分区器 { #readCheckpointedPartitionerFile }

```scala
readCheckpointedPartitionerFile(
  sc: SparkContext,
  checkpointDirPath: String): Option[Partitioner]
```

readCheckpointedPartitionerFile 打开[分区器文件](#checkpointPartitionerFileName)，缓冲区大小取决于配置属性 [spark.buffer.size](../configuration-properties.md)。

readCheckpointedPartitionerFile 从[默认 Serializer](../SparkEnv.md#serializer) 获取一个新的 [SerializerInstance](../serializer/Serializer.md#newInstance)。

readCheckpointedPartitionerFile 请求该 SerializerInstance [反序列化输入流](../serializer/SerializerInstance.md#deserializeStream)，并从分区器文件中[读取 Partitioner](../serializer/DeserializationStream.md#readObject)。

readCheckpointedPartitionerFile 记录如下 DEBUG 日志，并返回该分区器。

```text
Read partitioner from [partitionerFilePath]
```

出现 FileNotFoundException 或任何非致命异常时，readCheckpointedPartitionerFile 会在日志中记录相应的消息，并返回 None。

从 ReliableCheckpointRDD 获取 [Partitioner](#partitioner) 时，会使用 readCheckpointedPartitionerFile。

## 日志 { #logging }

为 `org.apache.spark.rdd.ReliableCheckpointRDD$` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.rdd.ReliableCheckpointRDD$=ALL
```

参见[日志](../spark-logging.md)。

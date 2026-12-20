# HadoopRDD { #hadooprdd }

[HadoopRDD](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.rdd.HadoopRDD) 是一种 RDD，提供核心功能，用旧版 MapReduce API（[org.apache.hadoop.mapred](https://hadoop.apache.org/docs/current/api/org/apache/hadoop/mapred/package-summary.html)）读取存储在 HDFS、本地文件系统（所有节点都可访问）或任何 Hadoop 支持的文件系统 URI 中的数据。

调用 SparkContext.md[] 的以下方法会创建 HadoopRDD：

* `hadoopFile`
* `textFile`（示例中最常用！）
* `sequenceFile`

分区的类型为 `HadoopPartition`。

计算 HadoopRDD（即调用行动操作）时，日志中会出现 INFO 消息 `Input split:`。

```
scala> sc.textFile("README.md").count
...
15/10/10 18:03:21 INFO HadoopRDD: Input split: file:/Users/jacek/dev/oss/spark/README.md:0+1784
15/10/10 18:03:21 INFO HadoopRDD: Input split: file:/Users/jacek/dev/oss/spark/README.md:1784+1784
...
```

执行分区时会设置以下属性：

* *mapred.tip.id*：本次任务尝试所属任务的 ID
* *mapred.task.id*：任务尝试的 ID
* *mapred.task.is.map*：设为 `true`
* *mapred.task.partition*：分片 ID
* *mapred.job.id*

`HadoopRDD` 的 Spark 设置：

* *spark.hadoop.cloneConf*（默认值：`false`）：shouldCloneJobConf，即启动 Hadoop 作业前是否克隆 Hadoop 作业配置对象 `JobConf`。参见 [\[SPARK-2546\] Configuration object thread safety issue](https://issues.apache.org/jira/browse/SPARK-2546)。为 `true` 时，日志中会出现 DEBUG 消息 `Cloning Hadoop Configuration`。

可以在 [TaskContext](../scheduler/TaskContext.md) 上注册回调。

HadoopRDD 不会设置检查点，调用 `checkpoint()` 时什么也不做。

[CAUTION]
====
FIXME

* `InputMetrics` 是什么？
* `JobConf` 是什么？
* InputSplit `FileSplit` 和 `CombineFileSplit` 是什么？ * `InputFormat` 和 `Configurable` 的子类型有哪些？
* InputFormat 的 RecordReader 是什么？它会创建键和值，它们是什么？
* Hadoop Split 是什么？是 Hadoop 读取时的输入分片吗？参见 `InputFormat.getSplits` { #whats-hadoop-split-input-splits-for-hadoop-reads-see-inputformatgetsplits }
====

=== [[getPreferredLocations]] `getPreferredLocations` 方法

CAUTION: FIXME

=== [[getPartitions]] `getPartitions` 方法

HadoopRDD 的分区数（即 `getPartitions` 的返回值）用 `InputFormat.getSplits(jobConf, minPartitions)` 计算，其中 `minPartitions` 只是一个提示，表示至少想要多少个分区。既然只是提示，实际分区数不一定恰好等于给定的数目。

对于 `SparkContext.textFile`，输入格式类是 [org.apache.hadoop.mapred.TextInputFormat](https://hadoop.apache.org/docs/current/api/org/apache/hadoop/mapred/TextInputFormat.html)。

[org.apache.hadoop.mapred.FileInputFormat 的 javadoc](https://hadoop.apache.org/docs/current/api/org/apache/hadoop/mapred/FileInputFormat.html) 写道：

> FileInputFormat is the base class for all file-based InputFormats. This provides a generic implementation of getSplits(JobConf, int). Subclasses of FileInputFormat can also override the isSplitable(FileSystem, Path) method to ensure input-files are not split-up and are processed as a whole by Mappers.
>
> （FileInputFormat 是所有基于文件的 InputFormat 的基类，它提供了 getSplits(JobConf, int) 的通用实现。FileInputFormat 的子类还可以覆盖方法 isSplitable（FileSystem, Path），确保输入文件不被拆分，而是由 Mapper 整体处理。）

TIP: 阅读 [org.apache.hadoop.mapred.FileInputFormat.getSplits 的源码](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapred/FileInputFormat.java#L319)可能会有所启发。

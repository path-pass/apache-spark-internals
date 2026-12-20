# HadoopWriteConfigUtil { #hadoopwriteconfigutil }

`HadoopWriteConfigUtil[K, V]` 是[写入配置器](#implementations)的[抽象](#contract)，供 [SparkHadoopWriter](SparkHadoopWriter.md) [写出键值 RDD](SparkHadoopWriter.md#write) 时使用，服务于算子 [RDD.saveAsNewAPIHadoopDataset](rdd/PairRDDFunctions.md#saveAsNewAPIHadoopDataset) 和 [RDD.saveAsHadoopDataset](rdd/PairRDDFunctions.md#saveAsHadoopDataset)。

## 契约 { #contract }

### <span id="assertConf"> assertConf { #assertconf }

```scala
assertConf(
  jobContext: JobContext,
  conf: SparkConf): Unit
```

### <span id="closeWriter"> closeWriter { #closewriter }

```scala
closeWriter(
  taskContext: TaskAttemptContext): Unit
```

### <span id="createCommitter"> createCommitter { #createcommitter }

```scala
createCommitter(
  jobId: Int): HadoopMapReduceCommitProtocol
```

创建 [HadoopMapReduceCommitProtocol](HadoopMapReduceCommitProtocol.md) 提交器

以下情况会使用：

* 请求 `SparkHadoopWriter` [写出数据](SparkHadoopWriter.md#write)时

### <span id="createJobContext"> createJobContext { #createjobcontext }

```scala
createJobContext(
  jobTrackerId: String,
  jobId: Int): JobContext
```

### <span id="createTaskAttemptContext"> createTaskAttemptContext { #createtaskattemptcontext }

```scala
createTaskAttemptContext(
  jobTrackerId: String,
  jobId: Int,
  splitId: Int,
  taskAttemptId: Int): TaskAttemptContext
```

创建 Hadoop [TaskAttemptContext]({{ hadoop.api }}/org/apache/hadoop/mapreduce/TaskAttemptContext.html)

### <span id="initOutputFormat"> initOutputFormat { #initoutputformat }

```scala
initOutputFormat(
  jobContext: JobContext): Unit
```

### <span id="initWriter"> initWriter { #initwriter }

```scala
initWriter(
  taskContext: TaskAttemptContext,
  splitId: Int): Unit
```

### <span id="write"> write { #write }

```scala
write(
  pair: (K, V)): Unit
```

写出键值对

以下情况会使用：

* 调用 `SparkHadoopWriter` 的 [executeTask](SparkHadoopWriter.md#executeTask) 时

## 实现 { #implementations }

* [HadoopMapReduceWriteConfigUtil](HadoopMapReduceWriteConfigUtil.md)
* [HadoopMapRedWriteConfigUtil](HadoopMapRedWriteConfigUtil.md)

# SparkHadoopWriter 工具 { #sparkhadoopwriter-utility }

## <span id="write">（以 Hadoop OutputFormat 形式）写出键值 RDD { #writing-key-value-rdd-out-as-hadoop-outputformat }

```scala
write[K, V: ClassTag](
  rdd: RDD[(K, V)],
  config: HadoopWriteConfigUtil[K, V]): Unit
```

`write` 使用给定的 [HadoopWriteConfigUtil](HadoopWriteConfigUtil.md) 和一个 [HadoopMapReduceCommitProtocol](HadoopMapReduceCommitProtocol.md) 提交器，[运行一个 Spark 作业](SparkContext.md#runJob)，为给定键值 `RDD` 的所有分区[写出分区记录](#executeTask)。

写入任务的数量（_并行度_）等于给定键值 `RDD` 的分区数。

### <span id="write-internals"> 内部实现 { #internals }

<span id="write-commitJobId">
在内部，`write` 把给定 RDD 的 id 用作 `commitJobId`。

<span id="write-jobTrackerId">
`write` 用当前日期创建 `jobTrackerId`。

<span id="write-jobContext">
`write` 请求给定的 `HadoopWriteConfigUtil` 针对 [jobTrackerId](#write-jobTrackerId) 和 [commitJobId](#write-commitJobId) [创建 Hadoop JobContext](HadoopWriteConfigUtil.md#createJobContext)。

`write` 以 Hadoop [JobContext]({{ hadoop.api }}/api/org/apache/hadoop/mapreduce/JobContext.html) 为参数，调用给定 `HadoopWriteConfigUtil` 的 [initOutputFormat](HadoopWriteConfigUtil.md#initOutputFormat)。

`write` 调用给定 `HadoopWriteConfigUtil` 的 [assertConf](HadoopWriteConfigUtil.md#assertConf)。

`write` 请求给定的 `HadoopWriteConfigUtil` 针对 [commitJobId](#write-commitJobId) [创建 HadoopMapReduceCommitProtocol 提交器](HadoopWriteConfigUtil.md#createCommitter)。

`write` 以 [jobContext](#write-jobContext) 为参数，调用 `HadoopMapReduceCommitProtocol` 的 [setupJob](HadoopMapReduceCommitProtocol.md#setupJob)。

<span id="write-runJob"><span id="write-executeTask">
`write` 使用（给定 RDD 的）`SparkContext`，以 [executeTask](#executeTask) 作为分区函数，为给定的 RDD [异步运行一个 Spark 作业](SparkContext.md#runJob)。

<span id="write-commitJob">
最后，`write` 请求 [HadoopMapReduceCommitProtocol](#write-committer) [提交作业](HadoopMapReduceCommitProtocol.md#commitJob)，并记录如下 INFO 日志：

```text
Job [getJobID] committed.
```

### <span id="write-Throwable"> Throwable { #throwables }

如果出现任何 `Throwable`，`write` 会记录如下 ERROR 日志：

```text
Aborting job [getJobID].
```

<span id="write-abortJob">
`write` 请求 [HadoopMapReduceCommitProtocol](#write-committer) [中止作业](HadoopMapReduceCommitProtocol.md#abortJob)，并抛出 `SparkException`：

```text
Job aborted.
```

### <span id="write-usage"> 用法 { #usage }

以下情况会使用 `write`：

* [PairRDDFunctions.saveAsNewAPIHadoopDataset](rdd/PairRDDFunctions.md#saveAsNewAPIHadoopDataset)
* [PairRDDFunctions.saveAsHadoopDataset](rdd/PairRDDFunctions.md#saveAsHadoopDataset)

### <span id="executeTask"> 写出 RDD 分区 { #writing-rdd-partition }

```scala
executeTask[K, V: ClassTag](
  context: TaskContext,
  config: HadoopWriteConfigUtil[K, V],
  jobTrackerId: String,
  commitJobId: Int,
  sparkPartitionId: Int,
  sparkAttemptNumber: Int,
  committer: FileCommitProtocol,
  iterator: Iterator[(K, V)]): TaskCommitMessage
```

!!! FIXME
    待审校

`executeTask` 请求给定的 `HadoopWriteConfigUtil` [创建 TaskAttemptContext](HadoopWriteConfigUtil.md#createTaskAttemptContext)。

`executeTask` 请求给定的 `FileCommitProtocol` 用该 `TaskAttemptContext` [设置任务](FileCommitProtocol.md#setupTask)。

`executeTask` 以该 `TaskAttemptContext` 和给定的 `sparkPartitionId` 为参数，调用给定 `HadoopWriteConfigUtil` 的 [initWriter](HadoopWriteConfigUtil.md#initWriter)。

`executeTask` 执行 [initHadoopOutputMetrics](#initHadoopOutputMetrics)。

`executeTask` 写出 RDD 分区的所有行（来自给定的 `Iterator[(K, V)]`），即调用给定 `HadoopWriteConfigUtil` 的 [write](HadoopWriteConfigUtil.md#write)。最后，`executeTask` 调用给定 `HadoopWriteConfigUtil` 的 [closeWriter](HadoopWriteConfigUtil.md#closeWriter)，并请求给定的 `FileCommitProtocol` [提交任务](FileCommitProtocol.md#commitTask)。

每写出若干条记录后以及写出结束时，`executeTask` 都会更新向外部系统写出数据的指标（*bytesWritten* 和 *recordsWritten*）。

如果出现任何错误，`executeTask` 会调用给定 `HadoopWriteConfigUtil` 的 [closeWriter](HadoopWriteConfigUtil.md#closeWriter)，并请求给定的 `FileCommitProtocol` [中止任务](FileCommitProtocol.md#abortTask)。最后，`executeTask` 会记录如下 ERROR 日志：

```text
Task [taskAttemptID] aborted.
```

以下情况会使用 `executeTask`：

* 使用 `SparkHadoopWriter` 工具执行 [write](#write) 时

## 日志 { #logging }

为 `org.apache.spark.internal.io.SparkHadoopWriter` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.internal.io.SparkHadoopWriter=ALL
```

参见[日志](spark-logging.md)。

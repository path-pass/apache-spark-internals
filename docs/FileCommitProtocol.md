# FileCommitProtocol { #filecommitprotocol }

`FileCommitProtocol` 是[文件提交器](#implementations)的[抽象](#contract)，可以在写出键值对 RDD 及其分区时，设置、提交或中止 Spark 作业或任务。

[RDD.saveAsNewAPIHadoopDataset](rdd/PairRDDFunctions.md#saveAsNewAPIHadoopDataset) 和 [RDD.saveAsHadoopDataset](rdd/PairRDDFunctions.md#saveAsHadoopDataset) 这两个转换操作都会使用 `FileCommitProtocol`，它们使用 `SparkHadoopWriter` 工具[写出键值 RDD](SparkHadoopWriter.md#write)。

`FileCommitProtocol` 由工具方法 [FileCommitProtocol.instantiate](#instantiate) 创建。

## 契约 { #contract }

### 中止作业 { #abortJob }

```scala
abortJob(
  jobContext: JobContext): Unit
```

中止作业

以下情况会使用：

* 使用 `SparkHadoopWriter` 工具[写出键值 RDD](SparkHadoopWriter.md#write) 且写出失败时
* （Spark SQL）使用 `FileFormatWriter` 工具写出结构化查询的结果且写出失败时
* （Spark SQL）调用 `FileBatchWrite` 的 `abort` 时

### 中止任务 { #abortTask }

```scala
abortTask(
  taskContext: TaskAttemptContext): Unit
```

中止任务

以下情况会使用：

* 使用 `SparkHadoopWriter` 工具[写出 RDD 分区](SparkHadoopWriter.md#executeTask)时
* （Spark SQL）调用 `FileFormatDataWriter` 的 `abort` 时

### 提交作业 { #commitJob }

```scala
commitJob(
  jobContext: JobContext,
  taskCommits: Seq[TaskCommitMessage]): Unit
```

写出成功后提交作业

以下情况会使用：

* 使用 `SparkHadoopWriter` 工具[写出键值 RDD](SparkHadoopWriter.md#write) 时
* （Spark SQL）使用 `FileFormatWriter` 工具写出结构化查询的结果时
* （Spark SQL）调用 `FileBatchWrite` 的 `commit` 时

### 提交任务 { #commitTask }

```scala
commitTask(
  taskContext: TaskAttemptContext): TaskCommitMessage
```

以下情况会使用：

* 使用 `SparkHadoopWriter` 工具[写出 RDD 分区](SparkHadoopWriter.md#executeTask)时
* （Spark SQL）调用 `FileFormatDataWriter` 的 `commit` 时

### 随作业删除路径 { #deleteWithJob }

```scala
deleteWithJob(
  fs: FileSystem,
  path: Path,
  recursive: Boolean): Boolean
```

`deleteWithJob` 请求给定的 Hadoop [FileSystem]({{ hadoop.api }}/org/apache/hadoop/fs/FileSystem.html) 删除目录 `path`。

执行（Spark SQL 的）逻辑命令 `InsertIntoHadoopFsRelationCommand` 时使用

### 新建任务临时文件 { #newTaskTempFile }

```scala
newTaskTempFile(
  taskContext: TaskAttemptContext,
  dir: Option[String],
  spec: FileNameSpec): String
newTaskTempFile(
  taskContext: TaskAttemptContext,
  dir: Option[String],
  ext: String): String // @deprecated
```

构建一个临时文件的路径，供任务写入数据

参见：

* [HadoopMapReduceCommitProtocol](HadoopMapReduceCommitProtocol.md#newTaskTempFile)
* `DelayedCommitProtocol` ([Delta Lake]({{ book.delta }}/DelayedCommitProtocol#newTaskTempFile))

以下情况会使用：

* （[Spark SQL]({{ book.spark_sql }}/connectors/SingleDirectoryDataWriter/#write)）调用 `SingleDirectoryDataWriter` 的 `write` 写出一条记录时
* （[Spark SQL]({{ book.spark_sql }}/connectors/BaseDynamicPartitionDataWriter/#write)）调用 `BaseDynamicPartitionDataWriter` 的 `renewCurrentWriter` 时

### newTaskTempFileAbsPath { #newTaskTempFileAbsPath }

```scala
newTaskTempFileAbsPath(
  taskContext: TaskAttemptContext,
  absoluteDir: String,
  ext: String): String
```

以下情况会使用：

* （Spark SQL）调用 `DynamicPartitionDataWriter` 的 `write` 时

### 任务提交后 { #onTaskCommit }

```scala
onTaskCommit(
  taskCommit: TaskCommitMessage): Unit
```

以下情况会使用：

* （Spark SQL）调用 `FileFormatWriter` 的 `write` 时

### 设置作业 { #setupJob }

```scala
setupJob(
  jobContext: JobContext): Unit
```

以下情况会使用：

* 在[写出键值 RDD](SparkHadoopWriter.md#write) 的过程中，使用 `SparkHadoopWriter` 工具[写出 RDD 分区](SparkHadoopWriter.md#executeTask)时
* （Spark SQL）使用 `FileFormatWriter` 工具写出结构化查询的结果时
* （Spark SQL）调用 `FileWriteBuilder` 的 `buildForBatch` 时

### 设置任务 { #setupTask }

```scala
setupTask(
  taskContext: TaskAttemptContext): Unit
```

用 Hadoop [TaskAttemptContext]({{ hadoop.api }}/org/apache/hadoop/mapreduce/TaskAttemptContext.html) 设置任务

以下情况会使用：

* 在[写出键值 RDD](SparkHadoopWriter.md#write) 的过程中，请求 `SparkHadoopWriter` [写出 RDD 分区](SparkHadoopWriter.md#executeTask)时
* （Spark SQL）在写出结构化查询结果的过程中，使用 `FileFormatWriter` 工具写出 RDD 分区时
* （Spark SQL）调用 `FileWriterFactory` 的 `createWriter` 时

## 实现 { #implementations }

* [HadoopMapReduceCommitProtocol](HadoopMapReduceCommitProtocol.md)
* `ManifestFileCommitProtocol`（参见 [Spark Structured Streaming]({{ book.structured_streaming }}/datasources/file/ManifestFileCommitProtocol)）

## <span id="instantiate"> 实例化 FileCommitProtocol 提交器 { #instantiating-filecommitprotocol-committer }

```scala
instantiate(
  className: String,
  jobId: String,
  outputPath: String,
  dynamicPartitionOverwrite: Boolean = false): FileCommitProtocol
```

`instantiate` 会记录如下 DEBUG 日志：

```text
Creating committer [className]; job [jobId]; output=[outputPath]; dynamic=[dynamicPartitionOverwrite]
```

`instantiate` 尝试查找一个接收三个参数（两个 `String` 类型和一个 `Boolean` 类型）的构造方法，分别对应给定的 `jobId`、`outputPath` 和 `dynamicPartitionOverwrite` 标志。如果找到，`instantiate` 会记录如下 DEBUG 日志：

```text
Using (String, String, Boolean) constructor
```

如果出现 `NoSuchMethodException`，`instantiate` 会记录如下 DEBUG 日志：

```text
Falling back to (String, String) constructor
```

`instantiate` 尝试查找一个接收两个参数（都是 `String` 类型）的构造方法，分别对应给定的 `jobId` 和 `outputPath`。

使用两个 `String` 参数时，`instantiate` 要求给定的 `dynamicPartitionOverwrite` 标志处于禁用状态（`false`），否则抛出 `IllegalArgumentException`：

```text
requirement failed: Dynamic Partition Overwrite is enabled but the committer [className] does not have the appropriate constructor
```

以下情况会使用 `instantiate`：

* 请求 [HadoopMapRedWriteConfigUtil](HadoopMapRedWriteConfigUtil.md#createCommitter) 和 [HadoopMapReduceWriteConfigUtil](HadoopMapReduceWriteConfigUtil.md#createCommitter) 创建 [HadoopMapReduceCommitProtocol](HadoopMapReduceCommitProtocol.md) 提交器时
* （Spark SQL）执行逻辑命令 `InsertIntoHadoopFsRelationCommand`、`InsertIntoHiveDirCommand` 和 `InsertIntoHiveTable` 时
* （[Spark Structured Streaming]({{ book.structured_streaming }}/datasources/file/FileStreamSink/#addBatch)）请求 `FileStreamSink` 写出一个微批次的数据时

## 日志 { #logging }

为 `org.apache.spark.internal.io.FileCommitProtocol` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.internal.io.FileCommitProtocol=ALL
```

参见[日志](spark-logging.md)。

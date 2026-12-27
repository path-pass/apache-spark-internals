# HadoopMapRedCommitProtocol { #hadoopmapredcommitprotocol }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`HadoopMapRedCommitProtocol` 是一种 [HadoopMapReduceCommitProtocol](HadoopMapReduceCommitProtocol.md)，面向旧版 Hadoop API（`org.apache.hadoop.mapred`）的 `OutputCommitter`。

与 Hadoop 的 `OutputCommitter` 不同，`HadoopMapRedCommitProtocol` 是可序列化的。

## 创建实例 { #creating-instance }

创建 `HadoopMapRedCommitProtocol` 需要以下参数：

* <span id="jobId"> 作业 ID
* <span id="path"> 输出路径

用旧版 Hadoop API 保存 RDD 时（例如 `PairRDDFunctions.saveAsHadoopDataset`），`HadoopMapRedWriteConfigUtil` 会创建 `HadoopMapRedCommitProtocol`。

## 获取 OutputCommitter { #setupCommitter }

```scala
setupCommitter(
  context: NewTaskAttemptContext): OutputCommitter
```

`setupCommitter` 覆盖了 [HadoopMapReduceCommitProtocol](HadoopMapReduceCommitProtocol.md) 中的同名方法，在设置作业（`setupJob`）和任务（`setupTask`）时使用。

`setupCommitter` 返回 `JobConf`（Hadoop）中配置的 `OutputCommitter`，并记录如下 INFO 日志：

```text
Using output committer class [className]
```

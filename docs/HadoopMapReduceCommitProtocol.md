# HadoopMapReduceCommitProtocol { #hadoopmapreducecommitprotocol }

`HadoopMapReduceCommitProtocol` 是一种 [FileCommitProtocol](FileCommitProtocol.md)。

`HadoopMapReduceCommitProtocol` 是 `Serializable`（[Java]({{ java.api }}/java/io/Serializable.html)），以便随任务通过网络发送给 executor。

## 创建实例 { #creating-instance }

创建 `HadoopMapReduceCommitProtocol` 需要以下参数：

* <span id="jobId"> 作业 ID
* <span id="path"> 路径
* <span id="dynamicPartitionOverwrite"> `dynamicPartitionOverwrite` 标志（默认值：`false`）

以下情况会创建 `HadoopMapReduceCommitProtocol`：

* 请求 `HadoopWriteConfigUtil` [创建提交器](HadoopWriteConfigUtil.md#createCommitter)时
* 请求 `HadoopMapReduceWriteConfigUtil` [创建提交器](HadoopMapReduceWriteConfigUtil.md#createCommitter)时
* 请求 `HadoopMapRedWriteConfigUtil` [创建提交器](HadoopMapRedWriteConfigUtil.md#createCommitter)时

## 日志 { #logging }

为 `org.apache.spark.internal.io.HadoopMapReduceCommitProtocol` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.HadoopMapReduceCommitProtocol.name = org.apache.spark.internal.io.HadoopMapReduceCommitProtocol
logger.HadoopMapReduceCommitProtocol.level = all
```

参见[日志](spark-logging.md)。

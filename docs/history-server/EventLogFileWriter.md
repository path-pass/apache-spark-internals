# EventLogFileWriter { #eventlogfilewriter }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`EventLogFileWriter` 是对[事件日志写入器](#implementations)的[抽象](#contract)，它们把 JSON 格式的事件写入文件。

## 契约 { #contract }

方法 | 说明
-----|-----
<span id="start"> `start` | 初始化写入器
<span id="writeEvent"> `writeEvent` | 写入一个 JSON 格式的事件，可以选择立即刷新
<span id="stop"> `stop` | 停止写入器，表示应用程序已结束
<span id="logPath"> `logPath` | 日志的路径：单个文件的路径，或滚动日志的目录路径

[EventLoggingListener](EventLoggingListener.md) 使用 `start`、`writeEvent` 和 `stop`。

## 实现 { #implementations }

* <span id="SingleEventLogFileWriter"> `SingleEventLogFileWriter`：把所有事件写入一个文件。它的子类 `CompactedEventLogFileWriter` 用于写入压实（compaction）后的事件日志
* <span id="RollingEventLogFilesWriter"> `RollingEventLogFilesWriter`：把事件写入一个目录下的多个文件

### SingleEventLogFileWriter { #SingleEventLogFileWriter-details }

写入期间，文件名带有 `.inprogress` 后缀。停止时重命名文件，去掉该后缀。

### RollingEventLogFilesWriter { #RollingEventLogFilesWriter-details }

`RollingEventLogFilesWriter` 为每次应用程序尝试创建一个目录。写入事件之前，如果当前文件已写入的字节数（压缩前）加上该事件 JSON 字符串的长度，超过配置属性 `spark.eventLog.rolling.maxFileSize`（默认值：`128m`），就切换到新文件。

例如，没有应用程序尝试 ID 且使用 zstd 压缩时，目录结构如下：

```text
eventlog_v2_[appId]/
  appstatus_[appId].inprogress
  events_1_[appId].zstd
  events_2_[appId].zstd
```

`appstatus` 是一个空文件，用来表示应用程序的状态。停止时重命名该文件，去掉 `.inprogress` 后缀。

## 创建实例 { #creating-instance }

创建 `EventLogFileWriter` 需要以下参数：

* <span id="appId"> 应用程序 ID
* <span id="appAttemptId"> 应用程序尝试 ID（可选）
* <span id="logBaseDir"> 日志的根目录（URI）
* <span id="sparkConf"> [SparkConf](../SparkConf.md)
* <span id="hadoopConf"> Hadoop 的 `Configuration`

??? note "抽象类"

    `EventLogFileWriter` 是抽象类，不能直接创建。它是通过创建[具体的 EventLogFileWriter](#implementations) 间接创建的。

## 创建 EventLogFileWriter { #apply }

```scala
apply(
  appId: String,
  appAttemptId: Option[String],
  logBaseDir: URI,
  sparkConf: SparkConf,
  hadoopConf: Configuration): EventLogFileWriter
```

启用配置属性 `spark.eventLog.rolling.enabled`（默认值：`true`）时，`apply` 创建 [RollingEventLogFilesWriter](#RollingEventLogFilesWriter)；否则创建 [SingleEventLogFileWriter](#SingleEventLogFileWriter)。

创建 [EventLoggingListener](EventLoggingListener.md) 时使用 `apply`。

## 配置属性 { #configuration-properties }

配置属性 | 默认值 | 说明
---------|--------|-----
`spark.eventLog.compress` | `true` | 是否压缩事件日志
`spark.eventLog.compression.codec` | `zstd` | 压缩编解码器（`none` 表示不压缩）
`spark.eventLog.overwrite` | `false` | 是否覆盖已有的文件
`spark.eventLog.buffer.kb` | `100k` | 输出流的缓冲区大小
`spark.eventLog.excludedPatterns` | 空 | 不写入日志的事件名称（以逗号分隔）

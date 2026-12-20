# 配置属性 { #configuration-properties }

以下是 [EventLoggingListener](EventLoggingListener.md) 和 [HistoryServer](HistoryServer.md) 的配置属性。

## <span id="spark.eventLog"> spark.eventLog { #sparkeventlog }

### <span id="spark.eventLog.buffer.kb"><span id="EVENT_LOG_OUTPUT_BUFFER_SIZE"> buffer.kb { #bufferkb }

**spark.eventLog.buffer.kb**

写入输出流时使用的缓冲区大小

默认值：`100k`

### <span id="spark.eventLog.compress"><span id="EVENT_LOG_COMPRESS"> compress { #compress }

**spark.eventLog.compress**

启用事件压缩（使用 `CompressionCodec`）

默认值：`false`

### <span id="spark.eventLog.compression.codec"><span id="EVENT_LOG_COMPRESSION_CODEC"> compression.codec { #compressioncodec }

**spark.eventLog.compression.codec**

用于压缩事件日志的编解码器（需启用 [spark.eventLog.compress](#spark.eventLog.compress)）。
Spark 默认提供四种编解码器：lz4、lzf、snappy 和 zstd。
也可以用全限定类名指定编解码器。

默认值：`zstd`

### <span id="spark.eventLog.dir"><span id="EVENT_LOG_DIR"> dir { #dir }

**spark.eventLog.dir**

记录 Spark 事件的目录（例如 `hdfs://namenode:8021/directory`）

默认值：`/tmp/spark-events`

创建 [SparkContext](../SparkContext.md) 之前，该目录必须已存在

### <span id="spark.eventLog.enabled"><span id="EVENT_LOG_ENABLED"> enabled { #enabled }

**spark.eventLog.enabled**

启用 Spark 事件持久化

默认值：`false`

### <span id="spark.eventLog.erasureCoding.enabled"><span id="EVENT_LOG_ALLOW_EC"> erasureCoding.enabled { #erasurecodingenabled }

**spark.eventLog.erasureCoding.enabled**

默认值：`false`

### <span id="spark.eventLog.gcMetrics.youngGenerationGarbageCollectors"><span id="EVENT_LOG_GC_METRICS_YOUNG_GENERATION_GARBAGE_COLLECTORS"> gcMetrics.youngGenerationGarbageCollectors { #gcmetricsyounggenerationgarbagecollectors }

**spark.eventLog.gcMetrics.youngGenerationGarbageCollectors**

支持的新生代垃圾回收器名称。
名称通常是 `GarbageCollectorMXBean.getName` 的输出。

默认值：`Copy`, `PS Scavenge`, `ParNew`, `G1 Young Generation`（内置的新生代垃圾回收器）

### <span id="spark.eventLog.gcMetrics.oldGenerationGarbageCollectors"><span id="EVENT_LOG_GC_METRICS_OLD_GENERATION_GARBAGE_COLLECTORS"> gcMetrics.oldGenerationGarbageCollectors { #gcmetricsoldgenerationgarbagecollectors }

**spark.eventLog.gcMetrics.oldGenerationGarbageCollectors**

支持的老年代垃圾回收器名称。
名称通常是 `GarbageCollectorMXBean.getName` 的输出。

默认值：`MarkSweepCompact`, `PS MarkSweep`, `ConcurrentMarkSweep`, `G1 Old Generation`（内置的老年代垃圾回收器）

### <span id="spark.eventLog.logBlockUpdates.enabled"><span id="EVENT_LOG_BLOCK_UPDATES"> logBlockUpdates.enabled { #logblockupdatesenabled }

**spark.eventLog.logBlockUpdates.enabled**

控制是否通过 [EventLoggingListener](EventLoggingListener.md) 记录 RDD 数据块更新

默认值：`false`

### <span id="spark.eventLog.logStageExecutorMetrics"><span id="EVENT_LOG_STAGE_EXECUTOR_METRICS"> logStageExecutorMetrics { #logstageexecutormetrics }

**spark.eventLog.logStageExecutorMetrics**

控制是否将每个 executor 在各个阶段的指标峰值记录到事件日志中

默认值：`false`

### <span id="spark.eventLog.longForm.enabled"><span id="EVENT_LOG_CALLSITE_LONG_FORM"> longForm.enabled { #longformenabled }

**spark.eventLog.longForm.enabled**

默认值：`false`

### <span id="spark.eventLog.overwrite"><span id="EVENT_LOG_OVERWRITE"> overwrite { #overwrite }

**spark.eventLog.overwrite**

控制是否删除（或至少覆盖）已有的 [.inprogress](EventLoggingListener.md#inprogress) 事件日志文件

默认值：`false`

### <span id="spark.eventLog.rolling.enabled"><span id="EVENT_LOG_ENABLE_ROLLING"> rolling.enabled { #rollingenabled }

**spark.eventLog.rolling.enabled**

启用事件日志文件滚动。
启用后，每个事件日志文件的大小被限制在 [spark.eventLog.rolling.maxFileSize](#spark.eventLog.rolling.maxFileSize) 以内

默认值：`false`

### <span id="spark.eventLog.rolling.maxFileSize"><span id="EVENT_LOG_ROLLING_MAX_FILE_SIZE"> rolling.maxFileSize { #rollingmaxfilesize }

**spark.eventLog.rolling.maxFileSize**

事件日志文件滚动前的大小上限（需启用 [spark.eventLog.rolling.enabled](#spark.eventLog.rolling.enabled)）

默认值：`128m`

不得小于 10 MiB

## <span id="spark.history"> spark.history { #sparkhistory }

### <span id="spark.history.fs.logDirectory"> fs.logDirectory { #fslogdirectory }

**spark.history.fs.logDirectory**

事件日志文件所在的目录。启动历史服务器之前，该目录必须已存在。

默认值：`file:/tmp/spark-events`

### <span id="spark.history.kerberos.enabled"> kerberos.enabled { #kerberosenabled }

**spark.history.kerberos.enabled**

与启用了安全功能（Kerberos）的 HDFS 交互时，是否启用安全功能（`true` 为启用，`false` 为禁用）。

默认值：`false`

### <span id="spark.history.kerberos.keytab"> kerberos.keytab { #kerberoskeytab }

**spark.history.kerberos.keytab**

登录 Kerberos 时使用的 keytab。启用 `spark.history.kerberos.enabled` 时必填。

默认值：（空）

### <span id="spark.history.kerberos.principal"> kerberos.principal { #kerberosprincipal }

**spark.history.kerberos.principal**

Kerberos 主体（principal）。启用 `spark.history.kerberos.enabled` 时必填。

默认值：（空）

### <span id="spark.history.provider"><span id="PROVIDER"> provider { #provider }

**spark.history.provider**

[HistoryServer](HistoryServer.md#main) 所用 [ApplicationHistoryProvider](ApplicationHistoryProvider.md) 的全限定类名。

默认值：[org.apache.spark.deploy.history.FsHistoryProvider](FsHistoryProvider.md)

### <span id="spark.history.retainedApplications"> retainedApplications { #retainedapplications }

**spark.history.retainedApplications**

[HistoryServer](HistoryServer.md#retainedApplications) 应保留的 Spark 应用程序数量

默认值：`50`

### <span id="spark.history.store.path"><span id="LOCAL_STORE_DIR"> store.path { #storepath }

**spark.history.store.path**

用于缓存应用程序历史信息的本地目录

默认值：（未定义）（即所有历史信息都保存在内存中）

### <span id="spark.history.ui.maxApplications"><span id="HISTORY_UI_MAX_APPS"> ui.maxApplications { #uimaxapplications }

**spark.history.ui.maxApplications**

[HistoryServer](HistoryServer.md#maxApplications) 在 UI 中应显示的 Spark 应用程序数量

默认值：（无上限）

### <span id="spark.history.ui.port"><span id="HISTORY_SERVER_UI_PORT"> ui.port { #uiport }

**spark.history.ui.port**

历史服务器 web UI 的端口。

默认值：`18080`

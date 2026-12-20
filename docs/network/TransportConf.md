# TransportConf { #transportconf }

## 创建实例 { #creating-instance }

创建 `TransportConf` 需要以下参数：

* [模块名称](#module)
* <span id="conf"> `ConfigProvider`

以下情况会创建 `TransportConf`：

* 使用 `SparkTransportConf` 工具执行 [fromSparkConf](SparkTransportConf.md#fromSparkConf) 时
* 调用 `YarnShuffleService`（Spark on YARN）的 `serviceInit` 时

## <span id="module"> 模块名称 { #module-name }

创建 `TransportConf` 时会传入一个模块名称，表示这些传输相关的配置属性属于哪个模块。根据 [SparkTransportConf](SparkTransportConf.md#fromSparkConf)，取值如下：

* `shuffle`
* 对于 [NettyRpcEnv](../rpc/NettyRpcEnv.md#transportConf)，为 `rpc`
* 对于 [NettyRpcEnv](../rpc/NettyRpcEnv.md#downloadClient)，为 `files`

### <span id="getModuleName"> getModuleName { #getmodulename }

```java
String getModuleName()
```

`getModuleName` 返回[模块名称](#module)。

## <span id="getConfKey"> getConfKey { #getconfkey }

```java
String getConfKey(
  String suffix)
```

`getConfKey` 用[模块](#module)和给定的[后缀](#suffixes)创建配置属性的键：

```text
spark.[module].[suffix]
```

## 后缀 { #suffixes }

### <span id="SPARK_NETWORK_IO_MODE_KEY"><span id="io.mode"><span id="ioMode"> io.mode { #iomode }

* `nio`（默认）
* `epoll`

### <span id="SPARK_NETWORK_IO_PREFERDIRECTBUFS_KEY"><span id="io.preferDirectBufs"><span id="preferDirectBufs"> io.preferDirectBufs { #iopreferdirectbufs }

控制 Spark 是否优先在 Netty 中分配堆外字节缓冲区（`true` 为是，`false` 为否）。

默认值：`true`

### <span id="SPARK_NETWORK_IO_CONNECTIONTIMEOUT_KEY"><span id="io.connectionTimeout"> io.connectionTimeout { #ioconnectiontimeout }

### <span id="SPARK_NETWORK_IO_CONNECTIONCREATIONTIMEOUT_KEY"><span id="io.connectionCreationTimeout"> io.connectionCreationTimeout { #ioconnectioncreationtimeout }

### <span id="SPARK_NETWORK_IO_BACKLOG_KEY"><span id="io.backLog"><span id="backLog"> io.backLog { #iobacklog }

请求设置的传入连接队列最大长度

默认值：`-1`（无积压队列）

### <span id="SPARK_NETWORK_IO_NUMCONNECTIONSPERPEER_KEY"><span id="io.numConnectionsPerPeer"><span id="numConnectionsPerPeer"> io.numConnectionsPerPeer { #ionumconnectionsperpeer }

默认值：`1`

### <span id="SPARK_NETWORK_IO_SERVERTHREADS_KEY"><span id="io.serverThreads"> io.serverThreads { #ioserverthreads }

### <span id="SPARK_NETWORK_IO_CLIENTTHREADS_KEY"><span id="io.clientThreads"><span id="clientThreads"> io.clientThreads { #ioclientthreads }

默认值：`0`

### <span id="SPARK_NETWORK_IO_RECEIVEBUFFER_KEY"><span id="io.receiveBuffer"> io.receiveBuffer { #ioreceivebuffer }

### <span id="SPARK_NETWORK_IO_SENDBUFFER_KEY"><span id="io.sendBuffer"> io.sendBuffer { #iosendbuffer }

### <span id="SPARK_NETWORK_SASL_TIMEOUT_KEY"><span id="sasl.timeout"> sasl.timeout { #sasltimeout }

### <span id="SPARK_NETWORK_IO_MAXRETRIES_KEY"><span id="io.maxRetries"> io.maxRetries { #iomaxretries }

### <span id="SPARK_NETWORK_IO_RETRYWAIT_KEY"><span id="io.retryWait"><span id="ioRetryWaitTimeMs"> io.retryWait { #ioretrywait }

发生 `IOException` 后，重试前等待的时间。仅当 [maxIORetries](#maxIORetries) 大于 0 时才有意义。

默认值：`5s`

### <span id="SPARK_NETWORK_IO_LAZYFD_KEY"><span id="io.lazyFD"> io.lazyFD { #iolazyfd }

### <span id="SPARK_NETWORK_VERBOSE_METRICS"><span id="io.enableVerboseMetrics"><span id="verboseMetrics"> io.enableVerboseMetrics { #ioenableverbosemetrics }

启用 Netty 的详细内存指标

默认值：`false`

### <span id="SPARK_NETWORK_IO_ENABLETCPKEEPALIVE_KEY"><span id="io.enableTcpKeepAlive"> io.enableTcpKeepAlive { #ioenabletcpkeepalive }

## <span id="preferDirectBufsForSharedByteBufAllocators"> preferDirectBufsForSharedByteBufAllocators { #preferdirectbufsforsharedbytebufallocators }

[spark.network.io.preferDirectBufs](../configuration-properties.md#spark.network.io.preferDirectBufs) 的值。

## <span id="sharedByteBufAllocators"> sharedByteBufAllocators { #sharedbytebufallocators }

[spark.network.sharedByteBufAllocators.enabled](../configuration-properties.md#spark.network.sharedByteBufAllocators.enabled) 的值。

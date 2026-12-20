# Spark 历史服务器 { #spark-history-server }

**Spark 历史服务器** 是启用了事件日志收集（由配置属性 [spark.eventLog.enabled](configuration-properties.md#spark.eventLog.enabled) 控制）的 Spark 应用程序的 web UI。

![历史服务器的 web UI](../images/history-server/spark-history-server-webui.png)

Spark 历史服务器是 Spark [web UI](../webui/index.md) 的扩展。

可以用 shell 脚本 [start-history-server.sh](#start_history_server_sh) 启动 Spark 历史服务器，用 [stop-history-server.sh](#stop_history_server_sh) 停止它。

Spark 历史服务器支持自定义[配置属性](configuration-properties.md)，可以通过命令行选项 `--properties-file [propertiesFile]` 定义。属性文件中可以包含任何以 ``spark.`` 为前缀的有效 Spark 属性。

```text
$ ./sbin/start-history-server.sh --properties-file history.properties
```

如果没有显式指定，Spark 历史服务器使用默认配置文件，即 [spark-defaults.conf](../spark-properties.md#spark-defaults-conf)。

Spark 历史服务器可以重放 [EventLoggingListener](EventLoggingListener.md) 记录的事件日志文件中的事件。

## <span id="start_history_server_sh"> shell 脚本 start-history-server.sh { #start-history-serversh-shell-script }

shell 脚本 `$SPARK_HOME/sbin/start-history-server.sh`（其中 `SPARK_HOME` 是 Spark 的安装目录）用于启动一个 Spark 历史服务器实例。

```text
$ ./sbin/start-history-server.sh
starting org.apache.spark.deploy.history.HistoryServer, logging to .../spark/logs/spark-jacek-org.apache.spark.deploy.history.HistoryServer-1-japila.out
```

在内部，脚本 `start-history-server.sh`（通过 shell 脚本 `spark-daemon.sh`）启动独立应用程序 [org.apache.spark.deploy.history.HistoryServer](HistoryServer.md)。

```text
$ ./bin/spark-class org.apache.spark.deploy.history.HistoryServer
```

!!! tip
    使用 `spark-class` 直接启动 Spark 历史服务器时，可以在终端直接查看输出到标准输出的日志，因而可能更容易跟踪执行过程。

启动时，`start-history-server.sh` 会记录如下 INFO 日志：

```text
Started daemon with process name: [processName]
```

`start-history-server.sh` 通过 `SignalUtils` 为 `TERM`、`HUP`、`INT` 注册信号处理器，以便在收到这些信号时记录如下日志：

```text
RECEIVED SIGNAL [signal]
```

如果启用了安全功能（由配置属性 [spark.history.kerberos.enabled](configuration-properties.md#spark.history.kerberos.enabled) 控制），`start-history-server.sh` 会初始化安全设置。

`start-history-server.sh` 创建一个 `SecurityManager`。

`start-history-server.sh` 根据配置属性 [spark.history.provider](configuration-properties.md#spark.history.provider) 创建一个 [ApplicationHistoryProvider](ApplicationHistoryProvider.md)。

最后，`start-history-server.sh` 创建一个 [HistoryServer](HistoryServer.md)，并请求它绑定到配置属性 [spark.history.ui.port](configuration-properties.md#spark.history.ui.port) 指定的端口。

!!! note
    可以用环境变量 `SPARK_LOCAL_IP` 指定主机 IP（默认为 `0.0.0.0`）。

`start-history-server.sh` 会记录如下 INFO 日志：

```text
Bound HistoryServer to [host], and started at [webUrl]
```

`start-history-server.sh` 注册一个关闭钩子，用于调用 `HistoryServer` 实例的 `stop`。

## <span id="stop_history_server_sh"> shell 脚本 stop-history-server.sh { #stop-history-serversh-shell-script }

shell 脚本 `$SPARK_HOME/sbin/stop-history-server.sh`（其中 `SPARK_HOME` 是 Spark 的安装目录）用于停止正在运行的 Spark 历史服务器实例。

```text
$ ./sbin/stop-history-server.sh
stopping org.apache.spark.deploy.history.HistoryServer
```

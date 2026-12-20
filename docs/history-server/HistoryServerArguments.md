# HistoryServerArguments

`HistoryServerArguments` 是[历史服务器](index.md)的命令行解析器。

如果执行 `HistoryServerArguments` 时只带一个命令行参数，该参数会被视为事件日志目录。

```
$ ./sbin/start-history-server.sh /tmp/spark-events
```

不过，这种用法自 Spark 1.1.0 起已被弃用，日志中会出现如下 WARN 消息：

```
WARN HistoryServerArguments: Setting log directory through the command line is deprecated as of Spark 1.1.0. Please set this through spark.history.fs.logDirectory instead.
```

使用命令行选项 `--dir` 和 `-d` 时，也会出现同样的 WARN 消息。

命令行选项 `--properties-file [propertiesFile]` 指定包含自定义 [Spark 属性](../spark-properties.md)的文件。

!!! note

    如果没有显式指定，历史服务器使用默认配置文件，即 [spark-defaults.conf](../spark-properties.md#spark-defaults-conf)。

!!! tip

    为 `org.apache.spark.deploy.history.HistoryServerArguments` logger 启用 `WARN` 日志级别，即可查看其内部运行情况。

    在 `conf/log4j.properties` 中添加以下内容：

    ```
    log4j.logger.org.apache.spark.deploy.history.HistoryServerArguments=WARN
    ```

    参见[日志](../spark-logging.md)。

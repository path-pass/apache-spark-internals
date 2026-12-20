# 调试 Spark { #debugging-spark }

## 使用 spark-shell 和 IntelliJ IDEA { #using-spark-shell-and-intellij-idea }

设置用于配置 JVM JDWP 的环境变量 `SPARK_SUBMIT_OPTS`，然后启动 `spark-shell`。

```text
SPARK_SUBMIT_OPTS="-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=5005" ./bin/spark-shell
```

通过菜单 **Run > Attach to Local Process**，把 IntelliJ IDEA 附加到该 JVM 进程。

## 使用 sbt { #using-sbt }

执行 `sbt -jvm-debug 5005`，用 IntelliJ IDEA 连接到端口 `5005` 上的远程 JVM，并在 Spark 源代码中需要的行上设置断点。

```text
$ sbt -jvm-debug 5005
Listening for transport dt_socket at address: 5005
...
```

启动 Spark 上下文，就会触发断点。

```text
scala> val sc = new SparkContext(conf)
15/11/14 22:58:46 INFO SparkContext: Running Spark version 1.6.0-SNAPSHOT
```

!!! tip
    请阅读 IntelliJ IDEA 帮助中的 [Debugging](https://www.jetbrains.com/help/idea/debugging-code.html) 一章。

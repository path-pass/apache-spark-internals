# Spark 技巧 { #sparks-tips-and-tricks }

## 打印 Spark 脚本的启动命令 { #SPARK_PRINT_LAUNCH_COMMAND }

环境变量 `SPARK_PRINT_LAUNCH_COMMAND` 控制是否把 Spark 启动命令打印到标准错误输出。

Spark 的所有 shell 脚本在内部都使用 `org.apache.spark.launcher.Main` 类。该类会检查 `SPARK_PRINT_LAUNCH_COMMAND`，只要设置了它（任意值），就会打印出完整的启动命令行。

```text
$ SPARK_PRINT_LAUNCH_COMMAND=1 ./bin/spark-shell
Spark Command: /Library/Java/JavaVirtualMachines/Current/Contents/Home/bin/java -cp /Users/jacek/dev/oss/spark/conf/:/Users/jacek/dev/oss/spark/assembly/target/scala-2.11/spark-assembly-1.6.0-SNAPSHOT-hadoop2.7.1.jar:/Users/jacek/dev/oss/spark/lib_managed/jars/datanucleus-api-jdo-3.2.6.jar:/Users/jacek/dev/oss/spark/lib_managed/jars/datanucleus-core-3.2.10.jar:/Users/jacek/dev/oss/spark/lib_managed/jars/datanucleus-rdbms-3.2.9.jar -Dscala.usejavacp=true -Xms1g -Xmx1g org.apache.spark.deploy.SparkSubmit --master spark://localhost:7077 --class org.apache.spark.repl.Main --name Spark shell spark-shell
========================================
```

## 在 Spark shell 中查看 Spark 版本 { #show-spark-version-in-spark-shell }

在 spark-shell 中，使用 `sc.version` 或 `org.apache.spark.SPARK_VERSION` 查看 Spark 版本：

```text
scala> sc.version
res0: String = 1.6.0-SNAPSHOT

scala> org.apache.spark.SPARK_VERSION
res1: String = 1.6.0-SNAPSHOT
```

## 解析本地主机名 { #resolving-local-host-name }

如果遇到 Spark 无法解析本地主机名或 IP 地址的网络问题，可以用首选的环境变量 `SPARK_LOCAL_HOSTNAME` 指定自定义主机名，或用 `SPARK_LOCAL_IP` 指定自定义 IP，该 IP 之后会被解析为主机名。

Spark 会先检查这两个变量，再使用 [java.net.InetAddress.getLocalHost()](http://docs.oracle.com/javase/8/docs/api/java/net/InetAddress.html#getLocalHost--)（参见 [org.apache.spark.util.Utils.findLocalInetAddress()](https://github.com/apache/spark/blob/master/core/src/main/scala/org/apache/spark/util/Utils.scala#L759) 方法）。

Spark 完成解析后，日志中可能出现如下 WARN 消息：

```text
Your hostname, [hostname] resolves to a loopback address: [host-address]; using...
Set SPARK_LOCAL_IP if you need to bind to another address
```

## 在 Windows 7 上启动 Standalone Master 和 worker { #starting-standalone-master-and-workers-on-windows-7 }

Windows 平台没有启动脚本，Windows 7 用户可以用 [spark-class](../tools/spark-class.md) 启动 Spark Standalone。

```text
./bin/spark-class org.apache.spark.deploy.master.Master -h localhost
```

```text
./bin/spark-class org.apache.spark.deploy.worker.Worker spark://localhost:7077
```

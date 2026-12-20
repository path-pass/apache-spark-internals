# Shell 脚本 spark-shell { #spark-shell-shell-script }

**Spark shell** 是一个交互式环境，你可以在其中快速、方便地学会如何充分发挥 Apache Spark 的作用。

!!! tip
    Spark shell 特别适合快速的交互式原型开发。

Spark shell 底层是一个用 Scala 编写的独立 Spark 应用程序，提供带自动补全（按 `TAB` 键）的环境，你可以在其中运行即席查询，熟悉 Spark 的各项特性（这有助于开发自己的独立 Spark 应用程序）。它能即时给出反馈，是探索 Spark 众多功能的非常方便的工具。这也是 spark-overview.md#why-spark[Spark 非常适合处理任意规模数据集]的众多原因之一。

Spark shell 针对不同语言有不同的变体：Scala 用 `spark-shell`，Python 用 `pyspark`，R 用 `sparkR`。

可以用脚本 `spark-shell` 启动 Spark shell。

```text
$ ./bin/spark-shell
scala>
```

`spark-shell` 是 Scala REPL 的扩展，会自动把 spark-sql-SparkSession.md[SparkSession] 实例化为 `spark`（并把 SparkContext.md[] 实例化为 `sc`）。

```text
scala> :type spark
org.apache.spark.sql.SparkSession

// Learn the current version of Spark in use
scala> spark.version
res0: String = 2.1.0-SNAPSHOT
```

`spark-shell` 会导入 Scala SQL 的隐式定义和 `sql` 方法。

```text
scala> :imports
 1) import spark.implicits._       (59 terms, 38 are implicit)
 2) import spark.sql               (1 terms)
```

!!! note
    执行 `spark-shell` 时，实际上是按如下方式执行 spark-submit/index.md[Spark submit]：

    ```text
    org.apache.spark.deploy.SparkSubmit --class org.apache.spark.repl.Main --name Spark shell spark-shell
    ```
    
    设置 `SPARK_PRINT_LAUNCH_COMMAND` 即可看到要执行的完整命令。
    参见[打印 Spark 脚本的启动命令](../tips-and-tricks/index.md#SPARK_PRINT_LAUNCH_COMMAND)

## 使用 Spark shell { #using-spark-shell }

用脚本 `spark-shell`（位于目录 `bin` 中）启动 Spark shell。

```text
$ ./bin/spark-shell
Setting default log level to "WARN".
To adjust logging level use sc.setLogLevel(newLevel). For SparkR, use setLogLevel(newLevel).
WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
WARN ObjectStore: Failed to get database global_temp, returning NoSuchObjectException
Spark context Web UI available at http://10.47.71.138:4040
Spark context available as 'sc' (master = local[*], app id = local-1477858597347).
Spark session available as 'spark'.
Welcome to
      ____              __
     / __/__  ___ _____/ /__
    _\ \/ _ \/ _ `/ __/  '_/
   /___/ .__/\_,_/_/ /_/\_\   version 2.1.0-SNAPSHOT
      /_/

Using Scala version 2.11.8 (Java HotSpot(TM) 64-Bit Server VM, Java 1.8.0_112)
Type in expressions to have them evaluated.
Type :help for more information.

scala>
```

Spark shell 会替你创建一个名为 `spark` 的 spark-sql-SparkSession.md[SparkSession] 实例（这样第一天上手时，你不必了解自己动手创建的细节）。

```text
scala> :type spark
org.apache.spark.sql.SparkSession
```

此外，还会创建值 `sc`，它是 [SparkContext](../SparkContext.md) 的实例。

```text
scala> :type sc
org.apache.spark.SparkContext
```

要关闭 Spark shell，按 `Ctrl+D`，或者输入 `:q`（或 `:quit` 的任意前缀）。

```text
scala> :q
```

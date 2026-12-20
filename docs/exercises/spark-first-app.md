# 你的第一个 Spark 应用程序（使用 Scala 和 sbt）

本页给出用 [Scala](http://www.scala-lang.org/) 编程语言、以 [sbt](http://www.scala-sbt.org/) 为构建工具，开发并运行一个完整 Spark 应用程序的具体步骤。

!!! tip

    参见官方文档中 Quick Start 的 [Self-Contained Applications](http://people.apache.org/~pwendell/spark-nightly/spark-master-docs/latest/quick-start.html#self-contained-applications)。

名为 *SparkMe App* 的示例应用程序是……FIXME

## 概述

你将用 [sbt](http://www.scala-sbt.org/) 作为项目构建工具。它用 `build.sbt` 描述项目及其依赖，例如 Apache Spark 等的版本。

应用程序的主代码位于目录 `src/main/scala` 下的文件 `SparkMeApp.scala` 中。

这些文件就位后，执行 `sbt package` 会生成一个可以用 `spark-submit` 部署到 Spark 集群的包。

本示例将使用 Spark 的[本地模式](../local/index.md)。

## 项目构建：build.sbt

由 sbt 管理的 Scala 项目都在 `build.sbt` 中集中配置各项内容，包括用 `libraryDependencies` 声明的项目依赖。

*build.sbt*
```
name         := "SparkMe Project"
version      := "1.0"
organization := "pl.japila"

scalaVersion := "2.11.7"

libraryDependencies += "org.apache.spark" %% "spark-core" % "1.6.0-SNAPSHOT"  // <1>
resolvers += Resolver.mavenLocal
```

1. 使用 Spark 的开发版本 1.6.0-SNAPSHOT

## SparkMe 应用程序

该应用程序使用一个命令行参数（即 `args(0)`），也就是要处理的文件。程序读取该文件并打印行数。

```
package pl.japila.spark

import org.apache.spark.{SparkContext, SparkConf}

object SparkMeApp {
  def main(args: Array[String]) {
    val conf = new SparkConf().setAppName("SparkMe Application")
    val sc = new SparkContext(conf)

    val fileName = args(0)
    val lines = sc.textFile(fileName).cache

    val c = lines.count
    println(s"There are $c lines in $fileName")
  }
}
```

## sbt 版本：project/build.properties

sbt 启动器通过文件 `project/build.properties` 确定实际使用的 sbt 版本。

```
sbt.version=0.13.9
```

!!! tip

    有了这个文件，构建结果更可预测，因为 sbt 的版本不再取决于 sbt 启动器。

## 打包应用程序

执行 `sbt package` 打包应用程序。

```
➜  sparkme-app  sbt package
[info] Loading global plugins from /Users/jacek/.sbt/0.13/plugins
[info] Loading project definition from /Users/jacek/dev/sandbox/sparkme-app/project
[info] Set current project to SparkMe Project (in build file:/Users/jacek/dev/sandbox/sparkme-app/)
[info] Compiling 1 Scala source to /Users/jacek/dev/sandbox/sparkme-app/target/scala-2.11/classes...
[info] Packaging /Users/jacek/dev/sandbox/sparkme-app/target/scala-2.11/sparkme-project_2.11-1.0.jar ...
[info] Done packaging.
[success] Total time: 3 s, completed Sep 23, 2015 12:47:52 AM
```

该应用程序只用到 Spark 自带的类，所以 `package` 就够了。

`target/scala-2.11/sparkme-project_2.11-1.0.jar` 就是可以部署的最终应用程序。

## 把应用程序提交给 Spark（本地）

!!! note

    应用程序将部署到 `local[*]`。可以改成你可用的任何集群（参见在集群中运行 Spark）。

用 `spark-submit` 提交 SparkMe 应用程序，并指定要处理的文件（这是该应用程序唯一且必需的输入参数），例如项目的 `build.sbt`。

!!! note

    `build.sbt` 是 sbt 的构建定义，这里只是为了演示而把它用作输入文件。*任何* 文件都可以。

```
➜  sparkme-app  ~/dev/oss/spark/bin/spark-submit --master "local[*]" --class pl.japila.spark.SparkMeApp target/scala-2.11/sparkme-project_2.11-1.0.jar build.sbt
Using Spark's repl log4j profile: org/apache/spark/log4j-defaults-repl.properties
To adjust logging level use sc.setLogLevel("INFO")
15/09/23 01:06:02 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
15/09/23 01:06:04 WARN MetricsSystem: Using default name DAGScheduler for source because spark.app.id is not set.
There are 8 lines in build.sbt
```

!!! note

    忽略上面的两条 WARN 日志。

大功告成，衷心祝贺！

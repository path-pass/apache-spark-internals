== 练习：用 Scala 开发自定义 SparkListener 来监控 DAGScheduler

本示例展示如何开发自定义 Spark 监听器。应当先阅读 SparkListener.md[]，了解本示例的动机。

=== 要求

1. [IntelliJ IDEA](https://www.jetbrains.com/idea/)（如果你喜欢冒险，也可以只用 [sbt](http://www.scala-sbt.org/)）。
2. 能访问互联网，以下载 Apache Spark 的依赖。

=== 用 IntelliJ IDEA 搭建 Scala 项目

创建一个新项目 `custom-spark-listener`。

在 `build.sbt`（sbt 项目的主配置文件）中添加下面这行，加入对 Apache Spark 的依赖。

```
libraryDependencies += "org.apache.spark" %% "spark-core" % "2.0.1"
```

`build.sbt` 应如下所示：

[source, scala]
----
name := "custom-spark-listener"
organization := "pl.jaceklaskowski.spark"
version := "1.0"

scalaVersion := "2.11.8"

libraryDependencies += "org.apache.spark" %% "spark-core" % "2.0.1"
----

=== 自定义监听器：pl.jaceklaskowski.spark.CustomSparkListener

为自定义的 `SparkListener` 创建一个 Scala 类 `CustomSparkListener`。它应位于目录 `src/main/scala` 下（如果该目录不存在就创建一个）。

这个类的目的是拦截有关作业启动和任务完成的调度器事件。

[source,scala]
----
package pl.jaceklaskowski.spark

import org.apache.spark.scheduler.{SparkListenerStageCompleted, SparkListener, SparkListenerJobStart}

class CustomSparkListener extends SparkListener {
  override def onJobStart(jobStart: SparkListenerJobStart) {
    println(s"Job started with ${jobStart.stageInfos.size} stages: $jobStart")
  }

  override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit = {
    println(s"Stage ${stageCompleted.stageInfo.stageId} completed with ${stageCompleted.stageInfo.numTasks} tasks.")
  }
}
----

=== 创建可部署的包

打包自定义 Spark 监听器。在项目 `custom-spark-listener` 的主目录中执行命令 `sbt package`。

```
$ sbt package
[info] Loading global plugins from /Users/jacek/.sbt/0.13/plugins
[info] Loading project definition from /Users/jacek/dev/workshops/spark-workshop/solutions/custom-spark-listener/project
[info] Updating {file:/Users/jacek/dev/workshops/spark-workshop/solutions/custom-spark-listener/project/}custom-spark-listener-build...
[info] Resolving org.fusesource.jansi#jansi;1.4 ...
[info] Done updating.
[info] Set current project to custom-spark-listener (in build file:/Users/jacek/dev/workshops/spark-workshop/solutions/custom-spark-listener/)
[info] Updating {file:/Users/jacek/dev/workshops/spark-workshop/solutions/custom-spark-listener/}custom-spark-listener...
[info] Resolving jline#jline;2.12.1 ...
[info] Done updating.
[info] Compiling 1 Scala source to /Users/jacek/dev/workshops/spark-workshop/solutions/custom-spark-listener/target/scala-2.11/classes...
[info] Packaging /Users/jacek/dev/workshops/spark-workshop/solutions/custom-spark-listener/target/scala-2.11/custom-spark-listener_2.11-1.0.jar ...
[info] Done packaging.
[success] Total time: 8 s, completed Oct 27, 2016 11:23:50 AM
```

目录 `target/scala-2.11` 下会出现包含自定义调度器监听器的 jar 文件，例如 `target/scala-2.11/custom-spark-listener_2.11-1.0.jar`。

=== 在 Spark shell 中启用自定义监听器

启动 ../spark-shell.md[spark-shell]，并为额外的自定义监听器和包含该类的 jar 添加相应配置。

```
$ spark-shell \
  --conf spark.logConf=true \
  --conf spark.extraListeners=pl.jaceklaskowski.spark.CustomSparkListener \
  --driver-class-path target/scala-2.11/custom-spark-listener_2.11-1.0.jar
```

像下面这样创建一个 ../spark-sql-Dataset.md#implicits[Dataset]，并执行 `show` 之类的行动操作来启动作业：

```
scala> spark.read.text("README.md").count
[CustomSparkListener] Job started with 2 stages: SparkListenerJobStart(1,1473946006715,WrappedArray(org.apache.spark.scheduler.StageInfo@71515592, org.apache.spark.scheduler.StageInfo@6852819d),{spark.rdd.scope.noOverride=true, spark.rdd.scope={"id":"14","name":"collect"}, spark.sql.execution.id=2})
[CustomSparkListener] Stage 1 completed with 1 tasks.
[CustomSparkListener] Stage 2 completed with 1 tasks.
res0: Long = 7
```

带有 `[CustomSparkListener]` 的行来自你的自定义 Spark 监听器。恭喜！练习结束。

=== 附加题：在 Spark 应用程序中启用自定义监听器

TIP: 阅读 SparkContext.md#addSparkListener[注册 SparkListener]。

=== 问题

1. 在命令行中启用与在 Spark 应用程序内部启用相比，各有什么优缺点？

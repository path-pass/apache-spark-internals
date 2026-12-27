# ConsoleProgressBar { #consoleprogressbar }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`ConsoleProgressBar` 把活动阶段的进度显示到标准错误输出，即 `stderr`。它使用 [SparkStatusTracker](SparkStatusTracker.md) 定期轮询阶段的状态，并打印出包含多个任务的活动阶段。它会不断覆盖自身，使输出保持在一行内，同一时间最多显示前 3 个并发阶段。

```text
[Stage 0:====>          (316 + 4) / 1000][Stage 1:>                (0 + 0) / 1000][Stage 2:>                (0 + 0) / 1000]]]
```

进度信息包括阶段 ID、已完成的任务数、正在运行的任务数和任务总数。

!!! tip

    当你 `ssh` 到 worker 上并想查看活动阶段的进度时，`ConsoleProgressBar` 可能会很有用。

创建 [SparkContext](SparkContext.md) 时，如果启用了 [spark.ui.showConsoleProgress](configuration-properties.md#spark.ui.showConsoleProgress)，且 [org.apache.spark.SparkContext](SparkContext.md) logger 的日志级别为 `WARN` 或更高（即打印的消息更少，从而给 `ConsoleProgressBar` 留出“空间”），就会[创建 `ConsoleProgressBar`](#creating-instance)。

```scala
import org.apache.log4j._
Logger.getLogger("org.apache.spark.SparkContext").setLevel(Level.WARN)
```

为了美观地打印进度，`ConsoleProgressBar` 通过环境变量 `COLUMNS` 获取终端宽度，默认假定为 `80` 列。

阶段运行至少 `500` 毫秒后，进度条每隔 [spark.ui.consoleProgress.update.interval](webui/configuration-properties.md#spark.ui.consoleProgress.update.interval) 毫秒打印一次状态。

!!! note

    `ConsoleProgressBar` 显示进度前的 `500` 毫秒初始延迟不可配置。

按以下步骤在 Spark shell 中查看进度条：

```
$ ./bin/spark-shell --conf spark.ui.showConsoleProgress=true  # <1>

scala> sc.setLogLevel("OFF")  // <2>

import org.apache.log4j._
scala> Logger.getLogger("org.apache.spark.SparkContext").setLevel(Level.WARN)  // <3>

scala> sc.parallelize(1 to 4, 4).map { n => Thread.sleep(500 + 200 * n); n }.count  // <4>
[Stage 2:>                                                          (0 + 4) / 4]
[Stage 2:==============>                                            (1 + 3) / 4]
[Stage 2:=============================>                             (2 + 2) / 4]
[Stage 2:============================================>              (3 + 1) / 4]
```

1. 确保 `spark.ui.showConsoleProgress` 为 `true`，默认就是如此。
2. 关闭（`OFF`）根 logger（包括 Spark 的 logger）
3. 确保 `org.apache.spark.SparkContext` logger 的级别至少为 `WARN`。
4. 运行一个包含 4 个任务的作业，每个任务的休眠时间以 500 毫秒为基数，按任务序号每次增加 200 毫秒，以便观察进度条。

!!! tip

    [观看这段短视频](https://youtu.be/uEmcGo8rwek)，了解 ConsoleProgressBar 的实际效果。

可以用下面的示例看到进度条的完整效果，即控制台中同时显示 3 个并发阶段（取自 [\[SPARK-4017\] show progress bar in console #3029 下的一条评论](https://github.com/apache/spark/pull/3029#issuecomment-63244719)）：

```
> ./bin/spark-shell
scala> val a = sc.makeRDD(1 to 1000, 10000).map(x => (x, x)).reduceByKey(_ + _)
scala> val b = sc.makeRDD(1 to 1000, 10000).map(x => (x, x)).reduceByKey(_ + _)
scala> a.union(b).count()
```

## 创建 ConsoleProgressBar 实例 { #creating-instance }

`ConsoleProgressBar` 需要一个 [SparkContext](SparkContext.md)。

创建时，`ConsoleProgressBar` 读取配置属性 [spark.ui.consoleProgress.update.interval](webui/configuration-properties.md#spark.ui.consoleProgress.update.interval) 来设置更新间隔，并读取环境变量 `COLUMNS` 获取终端宽度（否则假定为 `80` 列）。

`ConsoleProgressBar` 启动内部定时器 `refresh progress`，由它执行 [refresh](#refresh) 并显示进度。

!!! note

    创建 [SparkContext](SparkContext.md) 时，如果启用了配置属性 [spark.ui.showConsoleProgress](configuration-properties.md#spark.ui.showConsoleProgress)，且 [org.apache.spark.SparkContext](SparkContext.md) logger 的日志级别为 `WARN` 或更高（即打印的消息更少，从而给 `ConsoleProgressBar` 留出“空间”），就会创建 `ConsoleProgressBar`。

!!! note

    创建之后，`ConsoleProgressBar` 在内部以 `_progressBar` 的形式提供。

## `finishAll` 方法 { #finishAll }

!!! caution

    FIXME

## `stop` 方法 { #stop }

```scala
stop(): Unit
```

`stop` 取消（停止）内部定时器。

!!! note

    [`SparkContext` 停止](SparkContext.md)时会执行 `stop`。

## `refresh` 内部方法 { #refresh }

```scala
refresh(): Unit
```

`refresh`……FIXME

!!! note

    `refresh progress` 定时线程定期执行 `refresh`。

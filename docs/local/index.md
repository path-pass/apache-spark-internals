# Spark local { #spark-local }

*Spark local* 是 Apache Spark 可用的运行环境之一。它是唯一不需要真正集群管理器的运行环境（因此很多人称之为 *伪集群*，不过 Spark 中确实存在伪集群这一概念，而且含义略有不同）。

以下 *master URL*（通过 [SparkConf.setMaster](../SparkConf.md) 方法或配置属性 [spark.master](../configuration-properties.md#spark.master) 指定）会使用 Spark local：

* *local*（恰好 1 个 CPU 核）

* *local[n]*（恰好 `n` 个 CPU 核）

* *local[\*]*（CPU 核总数等于本机可用的 CPU 核数）

* *local[n, m]*（恰好 `n` 个 CPU 核，任务失败时重试 `m` 次）

* *local[\*, m]*（CPU 核总数等于本机可用的 CPU 核数）

在内部，Spark local 使用 [LocalSchedulerBackend](LocalSchedulerBackend.md) 作为 [SchedulerBackend](../scheduler/SchedulerBackend.md) 和 [ExecutorBackend](../executor/ExecutorBackend.md)。

![Spark local 的架构](../images/diagrams/spark-local-architecture.png)

在这种非分布式的多线程运行环境中，Spark 在同一个 JVM 中创建所有主要执行组件，即 [driver](../driver.md) 和一个 [Executor](../executor/Executor.md)。

默认并行度是 master URL 中指定的线程数。这是唯一由 driver 执行任务的模式（driver 同时充当 driver 和唯一的 executor）。

local 模式无需事先做任何设置就能启动 Spark 应用程序，因此非常适合测试、调试或演示。

这种运行模式也称为 [Spark in-process](http://spark.apache.org/docs/latest/programming-guide.html#initializing-spark)（进程内 Spark），或者（较少见）*Spark 的本地版本*。

Spark 以 local 模式运行时，`SparkContext.isLocal` 返回 `true`。

```text
scala> sc.isLocal
res0: Boolean = true
```

[Spark shell](../tools/spark-shell.md) 默认使用 local 模式，master URL 为 `local[*]`。

```text
scala> sc.master
res0: String = local[*]
```

在 local 模式下，任务失败后不会重新执行（除非使用 local-with-retries master URL）。

在 local 模式下，[任务调度器](../scheduler/TaskScheduler.md)与任务调度后端 [LocalSchedulerBackend](LocalSchedulerBackend.md) 配合工作。

## Master URL { #master-url }

把 master URL 设为 `local`、`local[n]` 或最通用的 `local[*]`，就能以 local 模式运行 Spark。

URL 说明总共可以使用多少个线程：

* `local` 只使用 1 个线程。

* `local[n]` 使用 `n` 个线程。

* `local[*]` 使用的线程数等于 Java 虚拟机可用的处理器数（通过 [Runtime.getRuntime.availableProcessors()](https://docs.oracle.com/javase/8/docs/api/java/lang/Runtime.html#availableProcessors--) 获取该数值）。

!!! note

    如果 CPU 核数少于 master URL `local[n]` 中的 `n`，会怎样？调度会被 *“打乱”*，因为 Spark 会以为有更多 CPU 核可以执行任务。

* <span id="local-with-retries"></span> `local[N, maxFailures]`（称为 *local-with-retries*），其中 `N` 为 `*` 或要使用的线程数（如上所述），`maxFailures` 为配置属性 [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures) 的值。

## 任务提交（即 reviveOffers） { #task-submission }

**local 模式下的 TaskSchedulerImpl.submitTasks**

![](../images/taskscheduler-submitTasks-local-mode.png)

收到 `ReviveOffers` 或 `StatusUpdate` 消息时，[LocalEndpoint](LocalEndpoint.md) 通过 `TaskSchedulerImpl.resourceOffers` 向 `TaskSchedulerImpl` 提供资源 offer。

如果有一个或多个任务与该 offer 匹配，就通过 `executor.launchTask` 方法启动它们。

要启动的任务数由 master URL 中指定的线程数控制。executor 使用线程来运行这些任务。

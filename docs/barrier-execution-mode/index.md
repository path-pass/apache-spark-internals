---
title: 屏障执行模式
subtitle: 屏障调度
---

# 屏障执行模式 { #barrier-execution-mode }

**屏障执行模式（Barrier Execution Mode）**（_屏障调度，Barrier Scheduling_）对 [Spark 调度器](../scheduler/TaskScheduler.md) 提出了一项严格要求：[屏障阶段](#barrier-stage) 的所有任务要么同时启动，要么一个都不启动（因此需要一直等到所需资源可用）。此外，屏障阶段中只要有一个任务失败，整个阶段（以及其他任务）都会失败。

屏障执行模式下，并发执行的任务数上限由 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md) 决定（在[调度屏障作业](../scheduler/TaskSchedulerImpl.md#calculateAvailableSlots)时强制执行）。

屏障执行模式的目标是让基于 Apache Spark 的分布式深度学习更容易（甚至成为可能）。

转述 [dmlc/xgboost](https://github.com/dmlc/xgboost/issues/4793) 的说法，屏障执行模式确保：

1. [屏障阶段](#barrier-stage) 的所有任务一次性全部启动。如果任务槽（task slot）不够，就会抛出异常

1. 任务要么全部成功，要么全部失败。一旦有任务失败，Spark 会中止所有其他任务（[TaskScheduler](../scheduler/TaskScheduler.md) 会终止其他所有正在运行的任务），并重启整个屏障阶段

1. Spark 并不假定任务之间互不通信，恰恰相反：Spark 提供了 [BarrierTaskContext](BarrierTaskContext.md)，方便任务相互发现（例如 [barrier](BarrierTaskContext.md#barrier)、[allGather](BarrierTaskContext.md#allGather)）

1. 允许在失败时从一个已知状态（_检查点_）重新开始训练

摘自 [Design doc: Barrier Execution Mode]({{ spark.jira }}/SPARK-24582)：

> In Spark, a task in a stage doesn't depend on any other task in the same stage, and hence it can be scheduled independently.
>
>（在 Spark 中，阶段里的任务不依赖同一阶段中的其他任何任务，因此可以被独立调度。）

这让 Spark 可以根据需要自由地把任务分成若干批来调度。因此，5 个任务可以很轻松地在 1 个 CPU 核上分 5 个连续批次调度完成。这与 MPI（或非 MapReduce 的调度系统）不同，后者调度更灵活，也允许任务之间存在依赖。

[Design doc: Barrier Execution Mode]({{ spark.jira }}/SPARK-24582) 后文写道：

> In MPI, all workers start at the same time and pass messages around.
>
> To embed this workload in Spark, we need to introduce a new scheduling model, tentatively named **"barrier scheduling"**, which launches the tasks at the same time and provides users enough information and tooling to embed distributed DL training into a Spark pipeline.
>
>（在 MPI 中，所有 worker 同时启动并相互传递消息。要把这种工作负载嵌入 Spark，我们需要引入一种新的调度模型，暂定名为 **“屏障调度”**，它会同时启动任务，并为用户提供足够的信息和工具，把分布式深度学习训练嵌入到 Spark 管道中。）

## 屏障 RDD { #barrier-rdd }

**屏障 RDD（Barrier RDD）** 是一个 [RDDBarrier](RDDBarrier.md)。

## 屏障阶段 { #barrier-stage }

**屏障阶段（Barrier Stage）** 是至少包含一个[屏障 RDD](#barrier-rdd) 的 [Stage](../scheduler/Stage.md)。

## 抽象 { #abstractions }

* [BarrierTaskContext](BarrierTaskContext.md)
* [RDDBarrier](RDDBarrier.md)

## RDD.barrier 算子 { #barrier }

屏障执行模式基于 [RDD.barrier](../rdd/RDD.md#barrier) 算子，用来表明 Spark 调度器必须同时启动当前阶段的所有任务（并把当前阶段标记为[屏障阶段](#barrier-stage)）。

```scala
barrier(): RDDBarrier[T]
```

`RDD.barrier` 会创建一个 [RDDBarrier](RDDBarrier.md)，它带有支持屏障的 [mapPartitions](RDDBarrier.md#mapPartitions) 转换操作。

```scala
mapPartitions[S](
  f: Iterator[T] => Iterator[S],
  preservesPartitioning: Boolean = false): RDD[S]
```

在底层，`RDDBarrier.mapPartitions` 与普通的 `RDD.mapPartitions` 转换一样创建一个 [MapPartitionsRDD](../rdd/MapPartitionsRDD.md)，但会启用 [isFromBarrier](../rdd/MapPartitionsRDD.md#isFromBarrier) 标志。

* `Task` 有一个 [isBarrier](../scheduler/Task.md#isBarrier) 标志，表示该任务是否属于屏障阶段（默认：`false`）。

## isFromBarrier 标志 { #isFromBarrier }

如果一个 RDD 本身或至少一个父 RDD 是从 `RDDBarrier` 映射而来的，那么它就处于[屏障阶段](#barrier-stage)中。

[ShuffledRDD](../rdd/ShuffledRDD.md) 的 [isBarrier](../rdd/RDD.md#isBarrier) 标志始终是关闭的（`false`）。

[MapPartitionsRDD](../rdd/MapPartitionsRDD.md) 是唯一可以启用 [isBarrier](../rdd/RDD.md#isBarrier_) 标志的 RDD。

在所有转换操作中，只有 [RDDBarrier.mapPartitions](RDDBarrier.md#mapPartitions) 会创建启用了 [isFromBarrier](../rdd/MapPartitionsRDD.md#isFromBarrier) 标志的 [MapPartitionsRDD](../rdd/MapPartitionsRDD.md)。

## 不支持的 Spark 特性 { #unsupported-spark-features }

以下 Spark 特性不受支持：

* [基于推送的 Shuffle](../push-based-shuffle.md)
* [Executor 动态分配](../dynamic-allocation/index.md)

## 演示 { #demo }

为 [org.apache.spark.BarrierTaskContext](BarrierTaskContext.md#logging) logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

```scala
val tasksNum = 3
val nums = sc.parallelize(seq = 0 until 9, numSlices = tasksNum)
assert(nums.getNumPartitions == tasksNum)
```

打印出可用的分区以及每个分区中的记录数（用 Spark SQL 输出，更便于阅读）。

=== "Scala"

    ```scala
    import org.apache.spark.TaskContext
    nums
      .mapPartitions { it => Iterator.single((TaskContext.get.partitionId, it.size)) }
      .toDF("partitionId", "size")
      .show
    ```

```text
+-----------+----+
|partitionId|size|
+-----------+----+
|          0|   3|
|          1|   3|
|          2|   3|
+-----------+----+
```

### 分布式训练 { #distributed-training }

[RDD.barrier](../rdd/RDD.md#barrier) 会创建一个[屏障阶段](#barrier-stage)（一个 [RDDBarrier](RDDBarrier.md)）。

```scala
import org.apache.spark.rdd.RDDBarrier
assert(nums.barrier.isInstanceOf[RDDBarrier[_]])
```

使用 [RDD.mapPartitions](../rdd/RDD.md#mapPartitions) 转换来访问 [BarrierTaskContext](BarrierTaskContext.md)。

```scala
val barrierRdd = nums
  .barrier
  .mapPartitions { ns =>
    import org.apache.spark.{BarrierTaskContext, TaskContext}
    val ctx = TaskContext.get.asInstanceOf[BarrierTaskContext]
    val tid = ctx.partitionId()
    val port = 10000 + tid
    val host = "localhost"
    val message = s"A message from task $tid, e.g. $host:$port it listens at"
    val allTaskMessages = ctx.allGather(message)

    if (tid == 0) { // only Task 0 prints out status
      println(">>> Got host:port's from the other tasks")
      allTaskMessages.foreach(println)
    }

    if (tid == 0) { // only Task 0 prints out status
      println(">>> Starting a distributed training at the nodes...")
    }

    ctx.barrier() // this is BarrierTaskContext.barrier (not RDD.barrier)
                  // which can be confusing

    if (tid == 0) { // only Task 0 prints out status
      println(">>> All tasks have finished")
    }

    // return a model after combining (model) pieces from the nodes
    ns
  }
```

运行一次分布式计算（使用 [RDD.count](../rdd/RDD.md#count) 行动操作）。

```scala
barrierRdd.count()
```

控制台上应该会打印出 INFO 和 TRACE 消息（前提是为 [org.apache.spark.BarrierTaskContext](BarrierTaskContext.md#logging) logger 启用了 `ALL` 日志级别）。

```text
[Executor task launch worker for task 1.0 in stage 5.0 (TID 13)] INFO  org.apache.spark.BarrierTaskContext:60 - Task 13 from Stage 5(Attempt 0) has entered the global sync, current barrier epoch is 0.
...
[Executor task launch worker for task 1.0 in stage 5.0 (TID 13)] TRACE org.apache.spark.BarrierTaskContext:68 - Current callSite: CallSite($anonfun$runBarrier$2 at Logging.scala:68,org.apache.spark.BarrierTaskContext.$anonfun$runBarrier$2(BarrierTaskContext.scala:61)
...
[Executor task launch worker for task 1.0 in stage 5.0 (TID 13)] INFO  org.apache.spark.BarrierTaskContext:60 - Task 13 from Stage 5(Attempt 0) finished global sync successfully, waited for 1 seconds, current barrier epoch is 1.
...
```

打开 [web UI](http://localhost:4040/)，查看执行计划。

### 访问 MapPartitionsRDD { #access-mappartitionsrdd }

[MapPartitionsRDD](../rdd/MapPartitionsRDD.md) 是一个 `private[spark]` 类，因此要访问 `RDD.isBarrier` 方法，代码必须位于 `org.apache.spark` 包中。

在 spark-shell / Scala REPL 中用 `:paste -raw` 模式粘贴下面的代码。

```scala
package org.apache.spark

object IsBarrier {
  import org.apache.spark.rdd.RDD
  implicit class BypassPrivateSpark[T](rdd: RDD[T]) {
    def isBarrier = rdd.isBarrier
  }
}
```

```scala
import org.apache.spark.IsBarrier._
assert(barrierRdd.isBarrier)
```

## 示例 { #examples }

!!! tip "值得阅读和学习的源码示例"

### SynapseML { #synapseml }

[SynapseML 的 LightGBM on Apache Spark](https://microsoft.github.io/SynapseML/docs/features/lightgbm/about/#barrier-execution-mode) 可以在以下模块中配置为使用屏障执行模式：

* `synapse.ml.lightgbm.LightGBMClassifier`
* `synapse.ml.lightgbm.LightGBMRanker`
* `synapse.ml.lightgbm.LightGBMRegressor`

### XGBoost4J { #xgboost4j }

[XGBoost4J](https://xgboost.readthedocs.io/en/stable/jvm/index.html) 是 [xgboost](https://xgboost.readthedocs.io/en/stable/index.html) 的 JVM 包（xgboost 是一个经过优化的分布式梯度提升库，在[梯度提升（Gradient Boosting）](https://en.wikipedia.org/wiki/Gradient_boosting)框架下提供用于回归和分类的机器学习算法）。

[xgboost4j-spark](https://github.com/dmlc/xgboost/tree/v1.7.5/jvm-packages/xgboost4j-spark)（可以在 Apache Spark 上运行分布式 xgboost）中分布式训练的核心是 [XGBoost.trainDistributed](https://github.com/dmlc/xgboost/blob/v1.7.5/jvm-packages/xgboost4j-spark/src/main/scala/ml/dmlc/xgboost4j/scala/spark/XGBoost.scala#L370)。

其中有[一行熟悉的代码](https://github.com/dmlc/xgboost/blob/v1.7.5/jvm-packages/xgboost4j-spark/src/main/scala/ml/dmlc/xgboost4j/scala/spark/XGBoost.scala#L400)（使用 `RDD.barrier()`）创建了一个屏障阶段：

```scala
val boostersAndMetrics = trainingRDD.barrier().mapPartitions {
  // distributed training using XGBoost happens here
}
```

屏障 `mapPartitions` 代码块结束后，紧接着是 `RDD.collect()`，用来获取 XGBoost4J 特有的元数据（`booster` 和 `metrics`）：

```scala
val (booster, metrics) = boostersAndMetrics.collect()(0)
```

在屏障阶段内部（即 `mapPartitions` 代码块中），xgboost4j-spark [构建一个分布式 booster](https://github.com/dmlc/xgboost/blob/v1.7.5/jvm-packages/xgboost4j-spark/src/main/scala/ml/dmlc/xgboost4j/scala/spark/XGBoost.scala#L289)：

1. 启用检查点功能时，只有任务 0 负责保存检查点
1. 所有任务都会初始化所谓的[集合通信器（collective Communicator）](https://github.com/dmlc/xgboost/blob/v1.7.5/jvm-packages/xgboost4j/src/main/java/ml/dmlc/xgboost4j/java/Communicator.java#L16)以进行同步
1. xgboost4j-spark 使用 [XGBoostJNI](https://github.com/dmlc/xgboost/blob/v1.7.5/jvm-packages/xgboost4j/src/main/java/ml/dmlc/xgboost4j/java/XGBoostJNI.java#L29) 通过 JNI 与 XGBoost 通信
1. 只有任务 0 返回非空迭代器（这就是 `RDD.collect()(0)` 能拿到 `(booster, metrics)` 的原因）
1. 所有任务都会执行 [SXGBoost.train](https://github.com/dmlc/xgboost/blob/v1.7.5/jvm-packages/xgboost4j/src/main/scala/ml/dmlc/xgboost4j/scala/XGBoost.scala#L95)，最终进入 [XGBoost.trainAndSaveCheckpoint](https://github.com/dmlc/xgboost/blob/v1.7.5/jvm-packages/xgboost4j/src/main/scala/ml/dmlc/xgboost4j/scala/XGBoost.scala#L32)

## 延伸阅读 { #learn-more }

1. [SPIP: Support Barrier Execution Mode in Apache Spark]({{ spark.jira }}/SPARK-24374)（尤其是 [Design: Barrier execution mode]({{ spark.jira }}/SPARK-24582)）
1. [Barrier Execution Mode in Spark 3.0 - Part 1 : Introduction](https://blog.madhukaraphatak.com/barrier-execution-mode-part-1)

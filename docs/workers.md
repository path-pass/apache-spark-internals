# Workers

*Workers*（又称 *slaves*）是运行中的 Spark 实例，executor 驻留在其中执行任务。它们是 Spark 中的计算节点。

!!! caution

    FIXME worker 是否只属于 Spark Standalone?

!!! caution

    FIXME 每个 worker 会派生多少个 executor?

worker 接收序列化后的任务，并在线程池中运行它们。

它托管一个本地的 [Block Manager](storage/BlockManager.md)，为 Spark 集群中的其他 worker 提供数据块。worker 之间通过各自的 Block Manager 实例相互通信。

!!! caution

    FIXME 画一张 driver 与若干 worker 方框的示意图。

讲解 Spark 中的任务执行，理解 Spark 底层的执行模型。

Spark UI 中常见的新词汇

[创建 SparkContext 时](SparkContext.md)，每个 worker 会启动一个 executor。这是一个独立的进程（JVM），它也会加载你的 jar 包。executor 会反向连接到你的 driver 程序。这时 driver 就可以向它们发送命令，例如 `flatMap`、`map` 和 `reduceByKey`。driver 退出时，executor 也会关闭。

并不是每一步都会启动新进程。新进程只在构造 SparkContext 时于每个 worker 上启动一次。

executor 反序列化命令（之所以能做到，是因为它已经加载了你的 jar 包），并在某个分区上执行它。

简而言之，Spark 中的应用程序分三步执行：

1. 创建 RDD 图，即表示整个计算的 RDD DAG（有向无环图）。
2. 创建阶段图，即基于 RDD 图的阶段 DAG，它是一个逻辑执行计划。阶段是通过在 shuffle 边界处切分 RDD 图而得到的。
3. 根据该计划，在 worker 上调度并执行任务。

[在 WordCount 示例中](exercises/spark-examples-wordcount-spark-shell.md)，RDD 图如下：

file -> lines -> words -> per-word count -> global word count -> output

基于这个图，会创建两个阶段。*阶段（stage）* 的创建规则基于 *流水线（pipelining）* 的思想：尽可能多地把[窄转换](rdd/index.md)串在一起。具有“窄”依赖的 RDD 操作（如 `map()` 和 `filter()`）会被流水线化，在每个阶段中合并为一组任务。

最终，每个阶段只会对其他阶段存在 shuffle 依赖，而阶段内部可以计算多个操作。

在 WordCount 示例中，窄转换在 per-word count 处结束。因此会得到两个阶段：

* file -> lines -> words -> per-word count
* global word count -> output

阶段确定之后，Spark 会从[阶段](scheduler/Stage.md)生成[任务](scheduler/Task.md)。第一个阶段会创建 [ShuffleMapTask](scheduler/ShuffleMapTask.md)，最后一个阶段则创建 [ResultTask](scheduler/ResultTask.md)，因为最后一个阶段包含一个用来产生结果的行动操作。

生成的任务数量取决于文件的分布方式。假设你在三个不同节点上有 3 个不同的文件，第一个阶段就会生成 3 个任务：每个分区一个任务。

因此，不应把你的步骤直接对应到任务上。任务属于某个阶段，并与某个分区相关联。

每个阶段生成的任务数等于分区数。

## 清理 { #Cleanup }

!!! caution

    FIXME

## 设置 { #settings }

* `spark.worker.cleanup.enabled`（默认值：`false`）启用[清理](#Cleanup)。

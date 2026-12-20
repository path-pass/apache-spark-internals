# Spark 调度器 { #spark-scheduler }

**Spark 调度器（Spark Scheduler）** 是 Apache Spark 的核心组件，负责调度任务的执行。

Spark 调度器使用面向阶段的高层 [DAGScheduler](DAGScheduler.md) 和面向任务的底层 [TaskScheduler](TaskScheduler.md)。

## 阶段的执行 { #stage-execution }

[Stage](Stage.md) 的每个分区都会被转换成一个 [Task](Task.md)（对于 [ShuffleMapStage](ShuffleMapStage.md) 和 [ResultStage](ResultStage.md)，分别是 [ShuffleMapTask](ShuffleMapTask.md) 和 [ResultTask](ResultTask.md)）。

因此，提交一个阶段可能会触发一系列它所依赖的父阶段的执行。

![提交作业会触发该阶段及其父阶段的执行](../images/scheduler/job-stage.png)

提交 Spark 作业时，会创建一个新的阶段（阶段可以从头创建，如果其他作业已在使用，也可以被链接，即共享）。

![作业的 DAGScheduler 与阶段](../images/scheduler/scheduler-job-shuffles-result-stages.png)

`DAGScheduler` 把一个作业拆分成一组 [Stage](Stage.md)。一个 `Stage` 包含一系列无需 shuffle 数据集即可完成的[窄转换](../rdd/index.md)，各阶段在 **shuffle 边界**（发生 shuffle 的地方）处分隔。因此，阶段就是在 shuffle 边界处切分 RDD 图的结果。

![阶段图](../images/scheduler/dagscheduler-stages.png)

shuffle 边界引入了一道屏障：阶段/任务必须等待前一个阶段完成后，才能获取 map 输出。

![DAGScheduler 把作业拆分为阶段](../images/scheduler/scheduler-job-splits-into-stages.png)

## 参考资料 { #resources }

* [Deep Dive into the Apache Spark Scheduler](https://databricks.com/session/apache-spark-scheduler),Xingbo Jiang(Databricks)

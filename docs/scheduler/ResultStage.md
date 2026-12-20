# ResultStage { #resultstage }

`ResultStage` 是作业的最终阶段，它把一个函数应用到目标 RDD 的一个或多个分区上，计算行动操作的结果。

![作业创建的第一个阶段是 ResultStage](../images/scheduler/dagscheduler-job-resultstage.png)

分区以分区 ID 集合 `partitions` 的形式给出，函数为 `func: (TaskContext, Iterator[_]) => _`。

![ResultStage 与分区](../images/scheduler/dagscheduler-resultstage-partitions.png)

== [[findMissingPartitions]] 查找缺失的分区

[source, scala]
----
findMissingPartitions(): Seq[Int]
----

NOTE: findMissingPartitions 是 scheduler:Stage.md#findMissingPartitions[Stage] 抽象的一部分。

findMissingPartitions……FIXME

.ResultStage.findMissingPartitions 与 ActiveJob
image::resultstage-findMissingPartitions.png[align="center"]

上图中，分区 1 和 2 尚未完成，`F` 表示 false，`T` 表示 true。

== [[func]] `func` 属性

CAUTION: FIXME

== [[setActiveJob]] `setActiveJob` 方法

CAUTION: FIXME

== [[removeActiveJob]] `removeActiveJob` 方法

CAUTION: FIXME

== [[activeJob]] `activeJob` 方法

[source, scala]
----
activeJob: Option[ActiveJob]
----

`activeJob` 返回与 `ResultStage` 关联的可选 `ActiveJob`。

CAUTION: FIXME 它在什么情况下会返回 `NONE`（空）？为什么？

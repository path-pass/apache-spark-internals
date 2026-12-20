# ResultStage { #resultstage }

`ResultStage` 是作业的最终阶段，它把一个函数应用到目标 RDD 的一个或多个分区上，计算行动操作的结果。

![作业创建的第一个阶段是 ResultStage](../images/scheduler/dagscheduler-job-resultstage.png)

分区以分区 ID 集合 `partitions` 的形式给出，函数为 `func: (TaskContext, Iterator[_]) => _`。

![ResultStage 与分区](../images/scheduler/dagscheduler-resultstage-partitions.png)

## 查找缺失的分区 { #findMissingPartitions }

```scala
findMissingPartitions(): Seq[Int]
```

!!! note

    findMissingPartitions 是 [Stage](Stage.md#findMissingPartitions) 抽象的一部分。

findMissingPartitions……FIXME

**ResultStage.findMissingPartitions 与 ActiveJob**

![](../images/scheduler/resultstage-findMissingPartitions.png)

上图中，分区 1 和 2 尚未完成，`F` 表示 false，`T` 表示 true。

## `func` 属性 { #func }

!!! caution

    FIXME

## `setActiveJob` 方法 { #setActiveJob }

!!! caution

    FIXME

## `removeActiveJob` 方法 { #removeActiveJob }

!!! caution

    FIXME

## `activeJob` 方法 { #activeJob }

```scala
activeJob: Option[ActiveJob]
```

`activeJob` 返回与 `ResultStage` 关联的可选 `ActiveJob`。

!!! caution

    FIXME 它在什么情况下会返回 `NONE`（空）？为什么？

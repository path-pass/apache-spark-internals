# AppStatusSource { #appstatussource }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`AppStatusSource` 是一个指标源（[Source](../metrics/Source.md)），用于报告当前应用程序的作业、阶段、任务和 executor 的状态计数。

`AppStatusSource` 以 `appStatus` 为名注册。

## 创建 AppStatusSource { #createSource }

```scala
createSource(
  conf: SparkConf): Option[AppStatusSource]
```

启用配置属性 `spark.metrics.appStatusSource.enabled`（默认值：`true`）时，`createSource` 创建一个 `AppStatusSource`；否则返回 `None`。

创建 [SparkContext](../SparkContext.md) 时使用 `createSource`。得到的 `AppStatusSource` 会传给 [AppStatusStore](AppStatusStore.md)，随后注册到 [MetricsSystem](../metrics/MetricsSystem.md)。

## 指标 { #metrics }

指标 | 说明
-----|-----
`jobDuration` | 最近一个完成的作业的耗时（毫秒）
`jobs.succeededJobs` | 成功的作业数
`jobs.failedJobs` | 失败的作业数
`stages.completedStages` | 完成的阶段数
`stages.failedStages` | 失败的阶段数
`stages.skippedStages` | 跳过的阶段数
`tasks.completedTasks` | 完成的任务数
`tasks.failedTasks` | 失败的任务数
`tasks.killedTasks` | 被杀死的任务数
`tasks.skippedTasks` | 跳过的任务数
`tasks.excludedExecutors` | 在应用程序级别排除 executor 的累计次数
`tasks.unexcludedExecutors` | 在应用程序级别解除排除 executor 的累计次数
`tasks.blackListedExecutors` | 已弃用，请使用 `tasks.excludedExecutors`
`tasks.unblackListedExecutors` | 已弃用，请使用 `tasks.unexcludedExecutors`

这些指标由 [AppStatusListener](AppStatusListener.md) 更新。作业、阶段和任务的计数，以及作业耗时，在作业结束时才更新；与排除 executor 有关的计数，在 executor 被排除或解除排除时更新。

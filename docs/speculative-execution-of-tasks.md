# 任务推测执行 { #speculative-execution-of-tasks }

*推测任务*（也称 *可推测任务* 或 *掉队任务*）是指比作业中大多数任务（FIXME 具体设置）运行得更慢的任务。

*任务推测执行* 是一种健康检查流程，用于找出需要 *推测执行* 的任务，即在某个阶段中，运行时长超过该任务集中所有已成功完成的任务的运行时长中位数的任务（FIXME 具体设置）。Spark 会把这类慢任务重新提交给另一个 worker，同时保留原任务并并行运行一个新副本。

在 spark-cluster.md[集群部署模式]下，如果启用了 configuration-properties.md#spark.speculation[spark.speculation]，这个线程会随 `TaskSchedulerImpl` 一起启动。等待一个 `spark.speculation.interval` 后，该线程每隔 configuration-properties.md#spark.speculation.interval[spark.speculation.interval] 执行一次。

启用后，日志中应能看到以下 INFO 消息：

[source,plaintext]
----
Starting speculative execution thread
----

推测执行使用 scheduler:TaskSchedulerImpl.md#task-scheduler-speculation[`task-scheduler-speculation` 守护线程池](使用核心线程数为 1 的 `j.u.c.ScheduledThreadPoolExecutor`）。

含有可推测任务的作业应该会在推测任务仍在运行时完成，这些任务会继续运行，此时尚未发出 KILL 命令。

它使用 `checkSpeculatableTasks` 方法，请求 `rootPool` 检查是否有可推测任务。如果有，就调用 `SchedulerBackend` 的 scheduler:SchedulerBackend.md#reviveOffers[reviveOffers]。

CAUTION: FIXME 既然会启动副本，Spark 如何处理推测任务的重复结果？

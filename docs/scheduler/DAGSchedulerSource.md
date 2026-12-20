# DAGSchedulerSource { #dagschedulersource }

`DAGSchedulerSource` 是 [DAGScheduler](DAGScheduler.md#DAGSchedulerSource) 的[指标源](../metrics/Source.md)。

该指标源的名称为 **DAGScheduler**。

`DAGSchedulerSource` 输出以下指标：

* **stage.failedStages** - 失败的阶段数
* **stage.runningStages** - 正在运行的阶段数
* **stage.waitingStages** - 等待中的阶段数
* **job.allJobs** - 作业总数
* **job.activeJobs** - 活跃作业数

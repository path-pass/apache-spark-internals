# SparkStatusTracker { #sparkstatustracker }

`SparkStatusTracker` 是为 [SparkContext](SparkContext.md#statusTracker) 创建的，供 Spark 开发者访问 [AppStatusStore](#store) 以及以下信息：

* 所有活动作业的 ID
* 所有活动阶段的 ID
* 所有已知作业的 ID（可以限定为某个作业组）
* 所有已知 executor 的 `SparkExecutorInfo`
* 某个作业 ID 对应的 `SparkJobInfo`
* 某个阶段 ID 对应的 `SparkStageInfo`

## 创建实例 { #creating-instance }

创建 `SparkStatusTracker` 需要以下参数：

* <span id="sc"> [SparkContext](SparkContext.md)（*未使用*）
* <span id="store"> [AppStatusStore](status/AppStatusStore.md)

以下情况会创建 `SparkStatusTracker`：

* [创建](SparkContext.md#_statusTracker) `SparkContext` 时

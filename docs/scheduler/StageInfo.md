# StageInfo { #stageinfo }

`StageInfo` 是关于[阶段](#stageId)的元数据，由调度器传给 SparkListener。

## 创建实例 { #creating-instance }

创建 `StageInfo` 需要以下参数：

* <span id="stageId"> 阶段 ID
* <span id="attemptId"> 阶段尝试 ID
* <span id="name"> 名称
* <span id="numTasks"> 任务数
* <span id="rddInfos"> [RDDInfo](../storage/RDDInfo.md)
* <span id="parentIds"> 父阶段 ID
* <span id="details"> 详情
* <span id="taskMetrics"> [TaskMetrics](../executor/TaskMetrics.md)（默认值：`null`）
* <span id="taskLocalityPreferences"> [任务本地性偏好](TaskLocation.md)（默认值：空）
* <span id="shuffleDepId"> 可选的 shuffle 依赖 ID（默认值：未定义）

以下情况会创建 `StageInfo`：

* 使用 `StageInfo` 工具执行 [fromStage](#fromStage) 时
* 使用 Spark 历史服务器的 `JsonProtocol` 执行 [stageInfoFromJson](../history-server/JsonProtocol.md#stageInfoFromJson) 时

## <span id="fromStage"> fromStage 工具方法 { #fromstage-utility }

```scala
fromStage(
  stage: Stage,
  attemptId: Int,
  numTasks: Option[Int] = None,
  taskMetrics: TaskMetrics = null,
  taskLocalityPreferences: Seq[Seq[TaskLocation]] = Seq.empty): StageInfo
```

`fromStage`……FIXME

以下情况会使用 `fromStage`：

* [创建](Stage.md#_latestInfo) `Stage` 以及[创建新的阶段尝试](Stage.md#makeNewStageAttempt)时

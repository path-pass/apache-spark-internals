== [[StagesResource]] StagesResource

`StagesResource` 是……FIXME

[[paths]]
.StagesResource 的路径
[cols="1,1,2",options="header",width="100%"]
|===
| 路径
| HTTP 方法
| 说明

|
| GET
| <<stageList, stageList>>

| `{stageId: \d+}`
| GET
| <<stageData, stageData>>

| `{stageId: \d+}/{stageAttemptId: \d+}`
| GET
| <<oneAttemptData, oneAttemptData>>

| `{stageId: \d+}/{stageAttemptId: \d+}/taskSummary`
| GET
| <<taskSummary, taskSummary>>

| `{stageId: \d+}/{stageAttemptId: \d+}/taskList`
| GET
| <<taskList, taskList>>
|===

=== [[stageList]] `stageList` 方法

[source, scala]
----
stageList(@QueryParam("status") statuses: JList[StageStatus]): Seq[StageData]
----

`stageList`……FIXME

NOTE: 以下情况会使用 `stageList`：……FIXME

=== [[stageData]] `stageData` 方法

[source, scala]
----
stageData(
  @PathParam("stageId") stageId: Int,
  @QueryParam("details") @DefaultValue("true") details: Boolean): Seq[StageData]
----

`stageData`……FIXME

NOTE: 以下情况会使用 `stageData`：……FIXME

=== [[oneAttemptData]] `oneAttemptData` 方法

[source, scala]
----
oneAttemptData(
  @PathParam("stageId") stageId: Int,
  @PathParam("stageAttemptId") stageAttemptId: Int,
  @QueryParam("details") @DefaultValue("true") details: Boolean): StageData
----

`oneAttemptData`……FIXME

NOTE: 以下情况会使用 `oneAttemptData`：……FIXME

=== [[taskSummary]] `taskSummary` 方法

[source, scala]
----
taskSummary(
  @PathParam("stageId") stageId: Int,
  @PathParam("stageAttemptId") stageAttemptId: Int,
  @DefaultValue("0.05,0.25,0.5,0.75,0.95") @QueryParam("quantiles") quantileString: String)
: TaskMetricDistributions
----

`taskSummary`……FIXME

NOTE: 以下情况会使用 `taskSummary`：……FIXME

=== [[taskList]] `taskList` 方法

[source, scala]
----
taskList(
  @PathParam("stageId") stageId: Int,
  @PathParam("stageAttemptId") stageAttemptId: Int,
  @DefaultValue("0") @QueryParam("offset") offset: Int,
  @DefaultValue("20") @QueryParam("length") length: Int,
  @DefaultValue("ID") @QueryParam("sortBy") sortBy: TaskSorting): Seq[TaskData]
----

`taskList`……FIXME

NOTE: 以下情况会使用 `taskList`：……FIXME

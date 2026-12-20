# StagesResource { #StagesResource }

`StagesResource` 是……FIXME

<span id="paths"></span>

**StagesResource 的路径**

| 路径 | HTTP 方法 | 说明 |
|---|---|---|
|  | GET | [stageList](#stageList) |
| `{stageId: \d+}` | GET | [stageData](#stageData) |
| `{stageId: \d+}/{stageAttemptId: \d+}` | GET | [oneAttemptData](#oneAttemptData) |
| `{stageId: \d+}/{stageAttemptId: \d+}/taskSummary` | GET | [taskSummary](#taskSummary) |
| `{stageId: \d+}/{stageAttemptId: \d+}/taskList` | GET | [taskList](#taskList) |

## `stageList` 方法 { #stageList }

```scala
stageList(@QueryParam("status") statuses: JList[StageStatus]): Seq[StageData]
```

`stageList`……FIXME

!!! note

    以下情况会使用 `stageList`：……FIXME

## `stageData` 方法 { #stageData }

```scala
stageData(
  @PathParam("stageId") stageId: Int,
  @QueryParam("details") @DefaultValue("true") details: Boolean): Seq[StageData]
```

`stageData`……FIXME

!!! note

    以下情况会使用 `stageData`：……FIXME

## `oneAttemptData` 方法 { #oneAttemptData }

```scala
oneAttemptData(
  @PathParam("stageId") stageId: Int,
  @PathParam("stageAttemptId") stageAttemptId: Int,
  @QueryParam("details") @DefaultValue("true") details: Boolean): StageData
```

`oneAttemptData`……FIXME

!!! note

    以下情况会使用 `oneAttemptData`：……FIXME

## `taskSummary` 方法 { #taskSummary }

```scala
taskSummary(
  @PathParam("stageId") stageId: Int,
  @PathParam("stageAttemptId") stageAttemptId: Int,
  @DefaultValue("0.05,0.25,0.5,0.75,0.95") @QueryParam("quantiles") quantileString: String)
: TaskMetricDistributions
```

`taskSummary`……FIXME

!!! note

    以下情况会使用 `taskSummary`：……FIXME

## `taskList` 方法 { #taskList }

```scala
taskList(
  @PathParam("stageId") stageId: Int,
  @PathParam("stageAttemptId") stageAttemptId: Int,
  @DefaultValue("0") @QueryParam("offset") offset: Int,
  @DefaultValue("20") @QueryParam("length") length: Int,
  @DefaultValue("ID") @QueryParam("sortBy") sortBy: TaskSorting): Seq[TaskData]
```

`taskList`……FIXME

!!! note

    以下情况会使用 `taskList`：……FIXME

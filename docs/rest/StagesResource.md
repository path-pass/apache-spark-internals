# StagesResource { #StagesResource }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`StagesResource` 是一种 [BaseAppResource](BaseAppResource.md)，处理与应用程序的阶段有关的 REST API 请求（`stages` 路径）。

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

    处理 HTTP 请求 `GET stages` 时使用 `stageList`。

## `stageData` 方法 { #stageData }

```scala
stageData(
  @PathParam("stageId") stageId: Int,
  @QueryParam("details") @DefaultValue("true") details: Boolean): Seq[StageData]
```

`stageData`……FIXME

!!! note

    处理 HTTP 请求 `GET stages/{stageId}` 时使用 `stageData`。

## `oneAttemptData` 方法 { #oneAttemptData }

```scala
oneAttemptData(
  @PathParam("stageId") stageId: Int,
  @PathParam("stageAttemptId") stageAttemptId: Int,
  @QueryParam("details") @DefaultValue("true") details: Boolean): StageData
```

`oneAttemptData`……FIXME

!!! note

    处理 HTTP 请求 `GET stages/{stageId}/{stageAttemptId}` 时使用 `oneAttemptData`。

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

    处理 HTTP 请求 `GET stages/{stageId}/{stageAttemptId}/taskSummary` 时使用 `taskSummary`。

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

    处理 HTTP 请求 `GET stages/{stageId}/{stageAttemptId}/taskList` 时使用 `taskList`。

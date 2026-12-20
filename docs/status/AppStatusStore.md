# AppStatusStore { #appstatusstore }

`AppStatusStore` 把 Spark 应用程序的状态存入[数据存储](#store)，并通过 [AppStatusListener](#listener) 监听状态变化。

## 创建实例 { #creating-instance }

创建 `AppStatusStore` 需要以下参数：

* <span id="store"> [KVStore](../core/KVStore.md)
* <span id="listener"> [AppStatusListener](../status/AppStatusListener.md)

`AppStatusStore` 由工具方法 [createLiveStore](#createLiveStore) 创建。

![Spark 应用程序中的 AppStatusStore](../images/core/AppStatusStore-createLiveStore.png)

## <span id="createLiveStore"> 为运行中的 Spark 应用程序创建内存存储 { #creating-in-memory-store-for-live-spark-application }

```scala
createLiveStore(
  conf: SparkConf,
  appStatusSource: Option[AppStatusSource] = None): AppStatusStore
```

`createLiveStore` 用 [InMemoryStore](../core/InMemoryStore.md) 和 [SparkConf](../SparkConf.md) 创建一个 [ElementTrackingStore](ElementTrackingStore.md)。

`createLiveStore` 用该 `ElementTrackingStore`、开启的 [live](../status/AppStatusListener.md#live) 标志和 `AppStatusSource` 创建一个 [AppStatusListener](../status/AppStatusListener.md)。

最后，用该 `ElementTrackingStore` 和 `AppStatusListener` 创建一个 [AppStatusStore](#creating-instance)。

以下情况会使用 `createLiveStore`：

* [创建](../SparkContext-creating-instance-internals.md#_statusStore) `SparkContext` 时

## <span id="SparkContext"> 访问 AppStatusStore { #accessing-appstatusstore }

可以通过 [SparkContext](../SparkContext.md#statusStore) 获取 `AppStatusStore`。

## <span id="SparkStatusTracker"> SparkStatusTracker { #sparkstatustracker }

`AppStatusStore` 用于创建 [SparkStatusTracker](../SparkStatusTracker.md)。

## <span id="SparkUI"> SparkUI { #sparkui }

`AppStatusStore` 用于创建 [SparkUI](../webui/SparkUI.md)。

## <span id="rddList"> RDDs { #rdds }

```scala
rddList(
  cachedOnly: Boolean = true): Seq[v1.RDDStorageInfo]
```

`rddList` 从 [KVStore](#store) 获取 `RDDStorageInfo` 的[视图](../core/KVStore.md#view)，根据给定的 `cachedOnly` 标志决定是否只包含已缓存 RDD 的存储信息。

以下情况会使用 `rddList`：

* 从 `AbstractApplicationResource` 获取 [RDD](../rest/AbstractApplicationResource.md#rddList) 时
* 创建 `StageTableBase`（并为 [AllStagesPage](../webui/AllStagesPage.md)、[JobPage](../webui/JobPage.md) 和 [PoolPage](../webui/PoolPage.md) 渲染阶段表）时
* 调用 `StoragePage` 的 [render](../webui/StoragePage.md#render) 时

## <span id="streamBlocksList"> 流数据块 { #streaming-blocks }

```scala
streamBlocksList(): Seq[StreamBlockData]
```

`streamBlocksList` 从 [KVStore](#store) 获取 `StreamBlockData` 的[视图](../core/KVStore.md#view)。

以下情况会使用 `streamBlocksList`：

* 调用 `StoragePage` 的 [render](../webui/StoragePage.md#render) 时

## <span id="stageList"> 阶段 { #stages }

```scala
stageList(
  statuses: JList[v1.StageStatus]): Seq[v1.StageData]
```

`stageList` 从 [KVStore](#store) 获取 `StageData` 的[视图](../core/KVStore.md#view)。

以下情况会使用 `stageList`：

* 从 `SparkStatusTracker` 获取[活动阶段的 ID](../SparkStatusTracker.md#getActiveStageIds) 时
* 从 `StagesResource` 获取[阶段](../rest/StagesResource.md#stages)时
* 调用 `AllStagesPage` 的 [render](../webui/AllStagesPage.md#render) 时

## <span id="jobsList"> 作业 { #jobs }

```scala
jobsList(
  statuses: JList[JobExecutionStatus]): Seq[v1.JobData]
```

`jobsList` 从 [KVStore](#store) 获取 `JobData` 的[视图](../core/KVStore.md#view)。

以下情况会使用 `jobsList`：

* 调用 `SparkStatusTracker` 的 [getJobIdsForGroup](../SparkStatusTracker.md#getJobIdsForGroup) 和 [getActiveJobIds](../SparkStatusTracker.md#getActiveJobIds) 时
* 从 `AbstractApplicationResource` 获取[作业](../rest/AbstractApplicationResource.md#jobsList)时
* 调用 `AllJobsPage` 的 [render](../webui/AllJobsPage.md#render) 时

## <span id="executorList"> Executor { #executors }

```scala
executorList(
  activeOnly: Boolean): Seq[v1.ExecutorSummary]
```

`executorList` 从 [KVStore](#store) 获取 `ExecutorSummary` 的[视图](../core/KVStore.md#view)。

以下情况会使用 `executorList`：

* FIXME

## <span id="appSummary"> 应用程序摘要 { #application-summary }

```scala
appSummary(): AppSummary
```

`appSummary` 调用 [KVStore](#store) 的 [read](../core/KVStore.md#read) 方法读取 `AppSummary`。

以下情况会使用 `appSummary`：

* 调用 `AllJobsPage` 的 [render](../webui/AllJobsPage.md#render) 时
* 调用 `AllStagesPage` 的 [render](../webui/AllStagesPage.md#render) 时

# LiveEntity { #liveentity }

`LiveEntity` 是运行中（_live_）Spark 应用程序的[实体](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### <span id="doUpdate"> doUpdate { #doupdate }

```scala
doUpdate(): Any
```

该实体数据的最新视图

以下情况会使用：

* 请求 `LiveEntity` [向存储写入数据](#write)时

## 实现 { #implementations }

* LiveExecutionData (Spark SQL)
* LiveExecutionData (Spark Thrift Server)
* LiveExecutor
* LiveExecutorStageSummary
* LiveJob
* LiveRDD
* LiveResourceProfile
* LiveSessionData
* LiveStage
* LiveTask
* SchedulerPool

## <span id="write"> 向存储写入数据 { #writing-out-to-store }

```scala
write(
  store: ElementTrackingStore,
  now: Long,
  checkTriggers: Boolean = false): Unit
```

`write`……FIXME

以下情况会使用 `write`：

* 调用 `AppStatusListener` 的 [update](AppStatusListener.md#update) 时
* 调用 `HiveThriftServer2Listener`（Spark Thrift Server）的 `updateStoreWithTriggerEnabled` 和 `updateLiveStore` 时
* 调用 `SQLAppStatusListener`（Spark SQL）的 `update` 时

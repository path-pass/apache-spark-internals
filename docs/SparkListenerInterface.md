# SparkListenerInterface { #sparklistenerinterface }

`SparkListenerInterface` 是[事件监听器](#implementations)的抽象，`SparkListenerBus` 会把[调度事件](SparkListenerBus.md#doPostEvent)通知给这些监听器。

`SparkListenerInterface` 用于拦截 Spark 调度器在 Spark 应用程序执行过程中发出的调度事件。

在 Spark 应用程序的分布式环境中，`SparkListenerInterface` 被大量用于管理内部组件之间的通信（例如 [web UI](webui/index.md)、[为历史服务器持久化事件](history-server/EventLoggingListener.md)、[Executor 动态分配](dynamic-allocation/ExecutorAllocationManager.md)、[跟踪 executor](HeartbeatReceiver.md)）。

可以通过 [SparkContext.addSparkListener](SparkContext.md#addSparkListener) 方法或配置属性 [spark.extraListeners](configuration-properties.md#spark.extraListeners)，在 Spark 应用程序中注册 `SparkListenerInterface`。

!!! tip
    为 [org.apache.spark.SparkContext](SparkContext.md#logging) logger 启用 `INFO` 日志级别，即可查看注册了哪些自定义 Spark 监听器以及注册时间。

## <span id="onApplicationEnd"> onApplicationEnd { #onapplicationend }

```scala
onApplicationEnd(
  applicationEnd: SparkListenerApplicationEnd): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerApplicationEnd 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onApplicationStart"> onApplicationStart { #onapplicationstart }

```scala
onApplicationStart(
  applicationStart: SparkListenerApplicationStart): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerApplicationStart 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onBlockManagerAdded"> onBlockManagerAdded { #onblockmanageradded }

```scala
onBlockManagerAdded(
  blockManagerAdded: SparkListenerBlockManagerAdded): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerBlockManagerAdded 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onBlockManagerRemoved"> onBlockManagerRemoved { #onblockmanagerremoved }

```scala
onBlockManagerRemoved(
  blockManagerRemoved: SparkListenerBlockManagerRemoved): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerBlockManagerRemoved 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onBlockUpdated"> onBlockUpdated { #onblockupdated }

```scala
onBlockUpdated(
  blockUpdated: SparkListenerBlockUpdated): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerBlockUpdated 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onEnvironmentUpdate"> onEnvironmentUpdate { #onenvironmentupdate }

```scala
onEnvironmentUpdate(
  environmentUpdate: SparkListenerEnvironmentUpdate): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerEnvironmentUpdate 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onExecutorAdded"> onExecutorAdded { #onexecutoradded }

```scala
onExecutorAdded(
  executorAdded: SparkListenerExecutorAdded): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerExecutorAdded 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onExecutorBlacklisted"> onExecutorBlacklisted { #onexecutorblacklisted }

```scala
onExecutorBlacklisted(
  executorBlacklisted: SparkListenerExecutorBlacklisted): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerExecutorBlacklisted 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onExecutorBlacklistedForStage"> onExecutorBlacklistedForStage { #onexecutorblacklistedforstage }

```scala
onExecutorBlacklistedForStage(
  executorBlacklistedForStage: SparkListenerExecutorBlacklistedForStage): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerExecutorBlacklistedForStage 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onExecutorMetricsUpdate"> onExecutorMetricsUpdate { #onexecutormetricsupdate }

```scala
onExecutorMetricsUpdate(
  executorMetricsUpdate: SparkListenerExecutorMetricsUpdate): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerExecutorMetricsUpdate 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onExecutorRemoved"> onExecutorRemoved { #onexecutorremoved }

```scala
onExecutorRemoved(
  executorRemoved: SparkListenerExecutorRemoved): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerExecutorRemoved 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onExecutorUnblacklisted"> onExecutorUnblacklisted { #onexecutorunblacklisted }

```scala
onExecutorUnblacklisted(
  executorUnblacklisted: SparkListenerExecutorUnblacklisted): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerExecutorUnblacklisted 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onJobEnd"> onJobEnd { #onjobend }

```scala
onJobEnd(
  jobEnd: SparkListenerJobEnd): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerJobEnd 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onJobStart"> onJobStart { #onjobstart }

```scala
onJobStart(
  jobStart: SparkListenerJobStart): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerJobStart 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onNodeBlacklisted"> onNodeBlacklisted { #onnodeblacklisted }

```scala
onNodeBlacklisted(
  nodeBlacklisted: SparkListenerNodeBlacklisted): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerNodeBlacklisted 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onNodeBlacklistedForStage"> onNodeBlacklistedForStage { #onnodeblacklistedforstage }

```scala
onNodeBlacklistedForStage(
  nodeBlacklistedForStage: SparkListenerNodeBlacklistedForStage): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerNodeBlacklistedForStage 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onNodeUnblacklisted"> onNodeUnblacklisted { #onnodeunblacklisted }

```scala
onNodeUnblacklisted(
  nodeUnblacklisted: SparkListenerNodeUnblacklisted): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerNodeUnblacklisted 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onOtherEvent"> onOtherEvent { #onotherevent }

```scala
onOtherEvent(
  event: SparkListenerEvent): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布自定义 SparkListenerEvent](SparkListenerBus.md#doPostEvent)时

## <span id="onSpeculativeTaskSubmitted"> onSpeculativeTaskSubmitted { #onspeculativetasksubmitted }

```scala
onSpeculativeTaskSubmitted(
  speculativeTask: SparkListenerSpeculativeTaskSubmitted): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerSpeculativeTaskSubmitted 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onStageCompleted"> onStageCompleted { #onstagecompleted }

```scala
onStageCompleted(
  stageCompleted: SparkListenerStageCompleted): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerStageCompleted 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onStageExecutorMetrics"> onStageExecutorMetrics { #onstageexecutormetrics }

```scala
onStageExecutorMetrics(
  executorMetrics: SparkListenerStageExecutorMetrics): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerStageExecutorMetrics 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onStageSubmitted"> onStageSubmitted { #onstagesubmitted }

```scala
onStageSubmitted(
  stageSubmitted: SparkListenerStageSubmitted): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerStageSubmitted 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onTaskEnd"> onTaskEnd { #ontaskend }

```scala
onTaskEnd(
  taskEnd: SparkListenerTaskEnd): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerTaskEnd 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onTaskGettingResult"> onTaskGettingResult { #ontaskgettingresult }

```scala
onTaskGettingResult(
  taskGettingResult: SparkListenerTaskGettingResult): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerTaskGettingResult 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onTaskStart"> onTaskStart { #ontaskstart }

```scala
onTaskStart(
  taskStart: SparkListenerTaskStart): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerTaskStart 事件](SparkListenerBus.md#doPostEvent)时

## <span id="onUnpersistRDD"> onUnpersistRDD { #onunpersistrdd }

```scala
onUnpersistRDD(
  unpersistRDD: SparkListenerUnpersistRDD): Unit
```

以下情况会使用：

* 请求 `SparkListenerBus` [发布 SparkListenerUnpersistRDD 事件](SparkListenerBus.md#doPostEvent)时

## 实现 { #implementations }

* EventFilterBuilder
* SparkFirehoseListener
* [SparkListener](SparkListener.md)

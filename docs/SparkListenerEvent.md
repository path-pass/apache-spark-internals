# SparkListenerEvent { #sparklistenerevent }

`SparkListenerEvent` 是[调度事件](#implementations)的[抽象](#contract)。

## 分发 SparkListenerEvent { #dispatching-sparklistenerevents }

一般来说，[SparkListenerBus](SparkListenerBus.md)（以及 `AsyncEventQueue`）是把 `SparkListenerEvent` 分发给已注册 [SparkListener](SparkListenerInterface.md) 的事件总线。

[LiveListenerBus](scheduler/LiveListenerBus.md) 是把 `SparkListenerEvent` 分发给已注册 [SparkListener](SparkListenerInterface.md) 的事件总线。

## Spark 历史服务器 { #spark-history-server }

事件被记录下来之后，Spark 历史服务器使用 `JsonProtocol` 工具执行 [sparkEventFromJson](history-server/JsonProtocol.md#sparkEventFromJson)。

## 契约 { #contract }

### <span id="logEvent"> logEvent { #logevent }

```scala
logEvent: Boolean
```

`logEvent` 控制 [EventLoggingListener](history-server/EventLoggingListener.md) 是否把该事件保存到事件日志中。

默认值：`true`

以下情况会使用 `logEvent`：

* 请求 `EventLoggingListener` [处理“其他”事件](history-server/EventLoggingListener.md#onOtherEvent)时

## 实现 { #implementations }

### <span id="SparkListenerApplicationEnd"> SparkListenerApplicationEnd { #sparklistenerapplicationend }

### <span id="SparkListenerApplicationStart"> SparkListenerApplicationStart { #sparklistenerapplicationstart }

### <span id="SparkListenerBlockManagerAdded"> SparkListenerBlockManagerAdded { #sparklistenerblockmanageradded }

### <span id="SparkListenerBlockManagerRemoved"> SparkListenerBlockManagerRemoved { #sparklistenerblockmanagerremoved }

### <span id="SparkListenerBlockUpdated"> SparkListenerBlockUpdated { #sparklistenerblockupdated }

### <span id="SparkListenerEnvironmentUpdate"> SparkListenerEnvironmentUpdate { #sparklistenerenvironmentupdate }

### <span id="SparkListenerExecutorAdded"> SparkListenerExecutorAdded { #sparklistenerexecutoradded }

### <span id="SparkListenerExecutorBlacklisted"> SparkListenerExecutorBlacklisted { #sparklistenerexecutorblacklisted }

### <span id="SparkListenerExecutorBlacklistedForStage"> SparkListenerExecutorBlacklistedForStage { #sparklistenerexecutorblacklistedforstage }

### <span id="SparkListenerExecutorMetricsUpdate"> SparkListenerExecutorMetricsUpdate { #sparklistenerexecutormetricsupdate }

### <span id="SparkListenerExecutorRemoved"> SparkListenerExecutorRemoved { #sparklistenerexecutorremoved }

### <span id="SparkListenerExecutorUnblacklisted"> SparkListenerExecutorUnblacklisted { #sparklistenerexecutorunblacklisted }

### <span id="SparkListenerJobEnd"> SparkListenerJobEnd { #sparklistenerjobend }

### <span id="SparkListenerJobStart"> SparkListenerJobStart { #sparklistenerjobstart }

### <span id="SparkListenerLogStart"> SparkListenerLogStart { #sparklistenerlogstart }

### <span id="SparkListenerNodeBlacklisted"> SparkListenerNodeBlacklisted { #sparklistenernodeblacklisted }

### <span id="SparkListenerNodeBlacklistedForStage"> SparkListenerNodeBlacklistedForStage { #sparklistenernodeblacklistedforstage }

### <span id="SparkListenerNodeUnblacklisted"> SparkListenerNodeUnblacklisted { #sparklistenernodeunblacklisted }

### <span id="SparkListenerSpeculativeTaskSubmitted"> SparkListenerSpeculativeTaskSubmitted { #sparklistenerspeculativetasksubmitted }

### <span id="SparkListenerStageCompleted"> SparkListenerStageCompleted { #sparklistenerstagecompleted }

### <span id="SparkListenerStageExecutorMetrics"> SparkListenerStageExecutorMetrics { #sparklistenerstageexecutormetrics }

### <span id="SparkListenerStageSubmitted"> SparkListenerStageSubmitted { #sparklistenerstagesubmitted }

### <span id="SparkListenerTaskEnd"> SparkListenerTaskEnd { #sparklistenertaskend }

[SparkListenerTaskEnd](SparkListenerTaskEnd.md)

### <span id="SparkListenerTaskGettingResult"> SparkListenerTaskGettingResult { #sparklistenertaskgettingresult }

### <span id="SparkListenerTaskStart"> SparkListenerTaskStart { #sparklistenertaskstart }

### <span id="SparkListenerUnpersistRDD"> SparkListenerUnpersistRDD { #sparklistenerunpersistrdd }

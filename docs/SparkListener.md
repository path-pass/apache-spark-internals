---
tags:
  - DeveloperApi
---

# SparkListener { #sparklistener }

`SparkListener` 扩展了[事件监听器](#implementations)的抽象 [SparkListenerInterface](SparkListenerInterface.md)，并为各个回调方法提供了空操作（no-op）实现。

## 实现 { #implementations }

* BarrierCoordinator
* SparkSession ([Spark SQL]({{ book.spark_sql }}/SparkSession/#registerContextListener))
* AppListingListener（Spark 历史服务器）
* [AppStatusListener](status/AppStatusListener.md)
* BasicEventFilterBuilder（Spark 历史服务器）
* [EventLoggingListener](history-server/EventLoggingListener.md)（Spark 历史服务器）
* ExecutionListenerBus
* [ExecutorAllocationListener](dynamic-allocation/ExecutorAllocationListener.md)
* ExecutorMonitor
* [HeartbeatReceiver](HeartbeatReceiver.md)
* HiveThriftServer2Listener（Spark Thrift Server）
* [SpillListener](SpillListener.md)
* SQLAppStatusListener ([Spark SQL]({{ book.spark_sql }}/SQLAppStatusListener/))
* SQLEventFilterBuilder
* [StatsReportListener](StatsReportListener.md)
* StreamingQueryListenerBus ([Spark Structured Streaming]({{ book.structured_streaming }}/StreamingQueryListenerBus/))

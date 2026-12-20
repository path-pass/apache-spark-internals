# SQLHistoryListener

`SQLHistoryListener` 是用于[历史服务器](index.md)的自定义 SQLListener。只有收到第一个 SparkListenerSQLExecutionStart 事件时，它才会把 SQL 标签页挂载到历史服务器的 web UI 上。此外，它还禁用了 [onExecutorMetricsUpdate](#onExecutorMetricsUpdate)。它还会[以略微不同的方式处理任务结束](#onTaskEnd)。

!!! note

    历史服务器对 SQL UI 的支持是在 SPARK-11206 Support SQL UI on the history server 中加入的。

!!! caution

    FIXME 添加该 JIRA 的链接。

## onOtherEvent { #onOtherEvent }

```scala
onOtherEvent(event: SparkListenerEvent): Unit
```

`SparkListenerSQLExecutionStart` 事件到达时，`onOtherEvent` 把 SQL 标签页挂载到 web UI 上，并把调用转交给父类 SQLListener。

## onTaskEnd { #onTaskEnd }

!!! caution

    FIXME

## 创建 SQLHistoryListener 实例 { #creating-instance }

`SQLHistoryListener` 由带有 `private[sql]` 访问修饰符的 `SQLHistoryListenerFactory` 类创建，该类是 `SparkHistoryListenerFactory` 的一种实现。

[`SparkUI` 为历史服务器创建 web UI](../webui/SparkUI.md#createHistoryUI) 时，`SQLHistoryListenerFactory` 类会作为 Java 服务注册在 `META-INF/services/org.apache.spark.scheduler.SparkHistoryListenerFactory` 中：

```
org.apache.spark.sql.execution.ui.SQLHistoryListenerFactory
```

!!! note

    加载该服务使用的是 Java 的 [ServiceLoader.load](https://docs.oracle.com/javase/8/docs/api/java/util/ServiceLoader.html#load-java.lang.Class-java.lang.ClassLoader-) 方法。

## onExecutorMetricsUpdate { #onExecutorMetricsUpdate }

`onExecutorMetricsUpdate` 什么也不做。

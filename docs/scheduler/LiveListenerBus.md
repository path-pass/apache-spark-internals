# LiveListenerBus { #livelistenerbus }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`LiveListenerBus` 是一个事件总线，负责把 Spark 事件分发给已注册的 [SparkListener](../SparkListener.md)。

![LiveListenerBus、SparkListenerEvent 及其发送方](../images/scheduler/spark-sparklistener-event-senders.png)

`LiveListenerBus` 是单 JVM 内的 [SparkListenerBus](../SparkListenerBus.md)，使用 [listenerThread 轮询事件](#listenerThread)。

!!! note
    事件队列是一个 [java.util.concurrent.LinkedBlockingQueue]({{ java.api }}/java/util/concurrent/LinkedBlockingQueue.html)，最多容纳 10000 个 `SparkListenerEvent` 事件。

## 创建实例 { #creating-instance }

创建 `LiveListenerBus` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)

请求 `SparkContext` [初始化](../SparkContext.md)时，会创建并[启动](#start) `LiveListenerBus`。

## <span id="queues"> 事件队列 { #event-queues }

```scala
queues: CopyOnWriteArrayList[AsyncEventQueue]
```

`LiveListenerBus` 管理多个 `AsyncEventQueue`。

[创建](#creating-instance) `LiveListenerBus` 时，`queues` 初始化为空。

以下情况会使用 `queues`：

* [向队列注册监听器](#addToQueue)
* [向所有队列发布事件](#post)
* 注销监听器
* [启动 LiveListenerBus](#start)

## <span id="metrics"> LiveListenerBusMetrics { #livelistenerbusmetrics }

```scala
metrics: LiveListenerBusMetrics
```

[初始化](#creating-instance) `LiveListenerBus` 时，会创建一个 `LiveListenerBusMetrics`。

[启动](#start) `LiveListenerBus` 时，会向 [MetricsSystem](../metrics/MetricsSystem.md) 注册 `metrics`。

`metrics` 用于：

* 每次[发布事件](#post)时递增已发布事件数
* [向队列添加监听器](#addToQueue)时创建 `AsyncEventQueue`

## <span id="start"> 启动 LiveListenerBus { #starting-livelistenerbus }

```scala
start(
  sc: SparkContext,
  metricsSystem: MetricsSystem): Unit
```

`start` 启动内部注册表 [queues](#queues) 中的所有 `AsyncEventQueue`。

最后，`start` 请求给定的 [MetricsSystem](../metrics/MetricsSystem.md) [注册](../metrics/MetricsSystem.md#registerSource) [LiveListenerBusMetrics](#metrics)。

以下情况会使用 `start`：

* [创建](../SparkContext-creating-instance-internals.md#setupAndStartListenerBus) `SparkContext` 时

## <span id="post"> 向所有队列发布事件 { #posting-event-to-all-queues }

```scala
post(
  event: SparkListenerEvent): Unit
```

`post` 把输入的 `event` 放入内部队列 `eventQueue`，并释放内部信号量 `eventLock`。由于队列最多容纳 10000 个事件，事件可能无法入队。入队失败时，就调用 [onDropEvent](#onDropEvent) 方法。

只有在启用了 `stopped` 标志时才能发布事件。

Spark 的各个组件发布事件时使用 `post`，例如 [SparkContext](../SparkContext.md)、[DAGScheduler](DAGScheduler.md)、[CoarseGrainedSchedulerBackend](CoarseGrainedSchedulerBackend.md) 和 [BlockManagerMasterEndpoint](../storage/BlockManagerMasterEndpoint.md)。

### <span id="postToQueues"> postToQueues { #posttoqueues }

```scala
postToQueues(
  event: SparkListenerEvent): Unit
```

`postToQueues`……FIXME

## <span id="onDropEvent"> 事件丢弃回调 { #event-dropped-callback }

```scala
onDropEvent(
  event: SparkListenerEvent): Unit
```

[发布 SparkListenerEvent 事件](#post)时，如果内部队列 `eventQueue` 已无法再添加事件，就会调用 `onDropEvent`。

它只是记录如下 ERROR 日志，并确保只记录一次。

```text
Dropping SparkListenerEvent because no remaining room in event queue. This likely means one of the SparkListeners is too slow and cannot keep up with the rate at which tasks are being started by the scheduler.
```

## <span id="stop"> 停止 LiveListenerBus { #stopping-livelistenerbus }

```scala
stop(): Unit
```

`stop` 释放内部信号量 `eventLock`，并等待 [listenerThread](#listenerThread) 结束。只有在所有事件都已发布，并且轮询 `eventQueue` 已经取不到任何事件之后，线程才会结束。

然后启用 `stopped` 标志。

## <span id="listenerThread"> 用于轮询事件的 listenerThread { #listenerthread-for-event-polling }

`LiveListenerBus` 使用一个名为 [SparkListenerBus](../SparkListenerBus.md) 的守护线程，确保只有在[监听器启动](#start)后才轮询事件队列，并且每次只取出一个事件。

## <span id="addToStatusQueue"> 向状态队列注册监听器 { #registering-listener-with-status-queue }

```scala
addToStatusQueue(
  listener: SparkListenerInterface): Unit
```

`addToStatusQueue` 把给定的 [SparkListenerInterface](../SparkListenerInterface.md) [添加](#addToQueue)到 appStatus 队列。

以下情况会使用 `addToStatusQueue`：

* 调用 `BarrierCoordinator` 的 `onStart` 时
* [创建](../SparkContext-creating-instance-internals.md#_statusStore) `SparkContext` 时
* 使用 `HiveThriftServer2` 工具执行 `createListenerAndUI` 时
* 请求 `SharedState`（[Spark SQL]({{ book.spark_sql }}/SharedState/)）创建 SQLAppStatusStore 时

## <span id="addToSharedQueue"> 向共享队列注册监听器 { #registering-listener-with-shared-queue }

```scala
addToSharedQueue(
  listener: SparkListenerInterface): Unit
```

`addToSharedQueue` 把给定的 [SparkListenerInterface](../SparkListenerInterface.md) [添加](#addToQueue)到 shared 队列。

以下情况会使用 `addToSharedQueue`：

* 请求 `SparkContext` [注册 SparkListener](../SparkContext.md) 以及[注册额外的 SparkListener](../SparkContext.md)时
* 创建 `ExecutionListenerBus`（Spark Structured Streaming）时

## <span id="addToManagementQueue"> 向 executorManagement 队列注册监听器 { #registering-listener-with-executormanagement-queue }

```scala
addToManagementQueue(
  listener: SparkListenerInterface): Unit
```

`addToManagementQueue` 把给定的 [SparkListenerInterface](../SparkListenerInterface.md) [添加](#addToQueue)到 executorManagement 队列。

以下情况会使用 `addToManagementQueue`：

* 调用 `ExecutorAllocationManager` 的 [start](../dynamic-allocation/ExecutorAllocationManager.md#start) 时
* [创建](../HeartbeatReceiver.md#creating-instance) `HeartbeatReceiver` 时

## <span id="addToEventLogQueue"> 向 eventLog 队列注册监听器 { #registering-listener-with-eventlog-queue }

```scala
addToEventLogQueue(
  listener: SparkListenerInterface): Unit
```

`addToEventLogQueue` 把给定的 [SparkListenerInterface](../SparkListenerInterface.md) [添加](#addToQueue)到 eventLog 队列。

以下情况会使用 `addToEventLogQueue`：

* 在已启用事件日志的情况下[创建](../SparkContext-creating-instance-internals.md#_eventLogger) `SparkContext` 时

## <span id="addToQueue"> 向队列注册监听器 { #registering-listener-with-queue }

```scala
addToQueue(
  listener: SparkListenerInterface,
  queue: String): Unit
```

`addToQueue` 在内部注册表 [queues](#queues) 中查找队列。

如果找到，`addToQueue` 请求该队列[添加给定的监听器](../ListenerBus.md#addListener)。

如果找不到，`addToQueue` 以给定的名称、[LiveListenerBusMetrics](#metrics) 和当前 `LiveListenerBus` 创建一个 `AsyncEventQueue`，并请求它[添加给定的监听器](../ListenerBus.md#addListener)。随后启动该 `AsyncEventQueue`，并把它加入内部注册表 [queues](#queues)。

以下情况会使用 `addToQueue`：

* 调用 `LiveListenerBus` 的 [addToSharedQueue](#addToSharedQueue)、[addToManagementQueue](#addToManagementQueue)、[addToStatusQueue](#addToStatusQueue)、[addToEventLogQueue](#addToEventLogQueue) 时
* 创建 `StreamingQueryListenerBus`（[Spark Structured Streaming]({{ book.structured_streaming }}/StreamingQueryListenerBus/)）时

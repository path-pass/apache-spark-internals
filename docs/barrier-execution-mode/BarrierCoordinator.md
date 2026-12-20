---
title: BarrierCoordinator
---

# 屏障协调器 RPC 端点 { #barrier-coordinator-rpc-endpoint }

`BarrierCoordinator` 是一个 [ThreadSafeRpcEndpoint](../rpc/RpcEndpoint.md#ThreadSafeRpcEndpoint)，在 `TaskSchedulerImpl` 执行 [maybeInitBarrierCoordinator](../scheduler/TaskSchedulerImpl.md#maybeInitBarrierCoordinator) 时注册为名为 **barrierSync** 的 RPC 端点。

`BarrierCoordinator` 负责[处理 RequestToSync 消息](#receiveAndReply)，以协调屏障任务的[全局同步](BarrierTaskContext.md#runBarrier)（通过 [allGather](BarrierTaskContext.md#allGather) 和 [barrier](BarrierTaskContext.md#barrier) 算子）。

换句话说，driver 在启动时会创建一个 `BarrierCoordinator`（确切地说是 [TaskSchedulerImpl](../scheduler/TaskSchedulerImpl.md#maybeInitBarrierCoordinator) 创建的），各个 [BarrierTaskContext](BarrierTaskContext.md) 通过 [RequestToSync](RequestToSync.md) 消息与它通信。`BarrierCoordinator` 会跟踪还需等待多少个任务；屏障阶段完成后，就可以向这些任务发回响应，让它们继续执行（这些任务会被[暂停](BarrierTaskContext.md#barrier)长达 365 天（!））。

## 创建实例 { #creating-instance }

创建 `BarrierCoordinator` 需要以下参数：

* <span id="timeoutInSecs"> 超时时间（秒）
* <span id="listenerBus"> [LiveListenerBus](../scheduler/LiveListenerBus.md)
* <span id="rpcEnv"> [RpcEnv](../rpc/RpcEnv.md)

以下情况会创建 `BarrierCoordinator`：

* `TaskSchedulerImpl` 执行 [maybeInitBarrierCoordinator](../scheduler/TaskSchedulerImpl.md#maybeInitBarrierCoordinator) 时

## 处理来自屏障任务的 RequestToSync 消息 { #receiveAndReply }

??? note "RpcEndpoint"

    ```scala
    receiveAndReply(
      context: RpcCallContext): PartialFunction[Any, Unit]
    ```

    `receiveAndReply` 是 [RpcEndpoint](../rpc/RpcEndpoint.md#receiveAndReply) 抽象的一部分。

`receiveAndReply` 处理 [RequestToSync](RequestToSync.md) 消息。

---

如果尚未注册，`receiveAndReply` 会在[屏障状态](#states)注册表中注册一个新的 `ContextBarrierId`（对应 [stageId](RequestToSync.md#stageId) 和 [stageAttemptId](RequestToSync.md#stageAttemptId)）。

!!! note "多个任务与一个 BarrierCoordinator"
    `receiveAndReply` 处理 [RequestToSync](RequestToSync.md) 消息，屏障阶段中的每个任务各发一条。
    在 `RequestToSync` 的所有属性中，只用到了 [numTasks](RequestToSync.md#numTasks)、[stageId](RequestToSync.md#stageId) 和 [stageAttemptId](RequestToSync.md#stageAttemptId)。

    收到第一条 `RequestToSync` 时，会把 [stageId](RequestToSync.md#stageId) 和 [stageAttemptId](RequestToSync.md#stageAttemptId) 组合成 `ContextBarrierId`，并连同 [numTasks](RequestToSync.md#numTasks) 一起注册。

`receiveAndReply` 在[屏障状态](#states)注册表中找到该阶段及该阶段尝试对应的 [ContextBarrierState](ContextBarrierState.md)，由它来[处理 RequestToSync](ContextBarrierState.md#handleRequest)。

## 屏障状态 { #states }

```scala
states: ConcurrentHashMap[ContextBarrierId, ContextBarrierState]
```

[创建](#creating-instance) `BarrierCoordinator` 时，会同时创建一个空的 `ConcurrentHashMap`（[Java]({{ java.api }}/java/util/concurrent/ConcurrentHashMap.html)）。

`states` 注册表用来记录所有活跃的屏障阶段尝试，以及对应的内部 [ContextBarrierState](ContextBarrierState.md)。

以下情况会使用 `states`：

* [onStop](#onStop) 时用于清理
* [cleanupBarrierStage](#cleanupBarrierStage) 时用于移除某个特定的阶段尝试
* [receiveAndReply](#receiveAndReply) 时用于处理 [RequestToSync](RequestToSync.md) 消息

## SparkListener { #listener }

[创建](#creating-instance) `BarrierCoordinator` 时，会同时创建一个 [SparkListener](../SparkListener.md)。

这个 `SparkListener` 用来[拦截 SparkListenerStageCompleted 事件](#onStageCompleted)。

这个 `SparkListener` 在[启动](#onStart)时通过 [addToStatusQueue](../scheduler/LiveListenerBus.md#addToStatusQueue) 注册，在[停止](#onStop)时被[移除](../scheduler/LiveListenerBus.md#removeListener)。

### onStageCompleted { #onStageCompleted }

??? note "SparkListener"

    ```scala
    onStageCompleted(
      stageCompleted: SparkListenerStageCompleted): Unit
    ```

    `onStageCompleted` 是 [SparkListenerInterface](../SparkListenerInterface.md#onStageCompleted) 抽象的一部分。

`onStageCompleted` 从给定的 `SparkListenerStageCompleted` 中取出阶段及其尝试编号，然后对它们执行 [cleanupBarrierStage](#cleanupBarrierStage)。

## 日志 { #logging }

为 `org.apache.spark.BarrierCoordinator` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.BarrierCoordinator.name = org.apache.spark.BarrierCoordinator
logger.BarrierCoordinator.level = all
```

参见 [日志](../spark-logging.md)。

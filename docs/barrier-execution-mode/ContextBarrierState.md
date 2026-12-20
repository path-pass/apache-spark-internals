# ContextBarrierState

`ContextBarrierState` 表示一个[屏障阶段](#barrierId)（及其[任务数](#numTasks)）的全局同步状态。

[BarrierCoordinator](BarrierCoordinator.md) 使用 `ContextBarrierState` 来[处理 RequestToSync 消息](#handleRequest)（并记录[活跃的屏障阶段尝试](BarrierCoordinator.md#states)）。

??? note "ContextBarrierState"
    `ContextBarrierState` 是 [BarrierCoordinator](BarrierCoordinator.md) 的一个 `private class`。

## 创建实例 { #creating-instance }

创建 `ContextBarrierState` 需要以下参数：

* [ContextBarrierId](#barrierId)
* <span id="numTasks"> 屏障阶段的任务数

以下情况会创建 `ContextBarrierState`：

* `BarrierCoordinator` [处理 RequestToSync 消息](BarrierCoordinator.md#receiveAndReply)，且消息对应一组新的阶段 ID 和阶段尝试 ID 时

### 屏障阶段尝试（ContextBarrierId） { #barrierId }

[创建](#creating-instance) `ContextBarrierState` 时，需要传入某个屏障阶段的 `ContextBarrierId`。

`ContextBarrierId` 通过阶段 ID 和阶段尝试 ID 唯一标识一个屏障阶段。

## 屏障轮次 { #barrierEpoch }

[创建](#creating-instance) `ContextBarrierState` 时，会把 `barrierEpoch` 计数器初始化为 `0`。

## 屏障任务 { #requesters }

```scala
requesters: ArrayBuffer[RpcCallContext]
```

`requesters` 是一个注册表，保存某次[屏障阶段尝试](#barrierId)中所有正在等待回复的屏障任务的 `RpcCallContext`。

在[处理 RequestToSync 请求](#handleRequest)时，只有当 `requesters` 中 `RpcCallContext` 的数量达到预期的[任务数](#numTasks)，这个 `ContextBarrierState` 才被视为成功完成。

[创建](#creating-instance) `ContextBarrierState` 时，会把 `requesters` 初始化为[任务数](#numTasks)大小。

只有当屏障任务的轮次与当前的 [barrierEpoch](#barrierEpoch) 一致时，[handleRequest](#handleRequest) 才会添加该屏障任务新的 `RpcCallContext`。

## TimerTask { #timerTask }

```scala
timerTask: TimerTask
```

`ContextBarrierState` 使用一个 `TimerTask`（[Java]({{ java.api }}/java/util/TimerTask.html)）来确保 `barrier()` 调用可以超时。

收到第一条全局同步消息时（[requesters](#requesters) 为空），`ContextBarrierState` 会在[处理 RequestToSync 消息](#handleRequest)的过程中调用 [initTimerTask](#initTimerTask)，创建一个 `TimerTask`（[Java]({{ java.api }}/java/util/TimerTask.html)）。随后立即调度这个 `TimerTask`，使其在 [spark.barrier.sync.timeout](../configuration-properties.md#spark.barrier.sync.timeout) 之后执行。

!!! note "spark.barrier.sync.timeout"
    由于 [spark.barrier.sync.timeout](../configuration-properties.md#spark.barrier.sync.timeout) 默认是 `365d`（1 年），这个 `TimerTask` 要到一年之后才会运行。

[cancelTimerTask](#cancelTimerTask) 会停止这个 `TimerTask`。

## 初始化 TimerTask { #initTimerTask }

```scala
initTimerTask(
  state: ContextBarrierState): Unit
```

`initTimerTask` 创建一个新的 `TimerTask`（[Java]({{ java.api }}/java/util/TimerTask.html)），它执行时会向所有 [requesters](#requesters) 发送一个带有以下消息的 `SparkException`，随后对这个 [ContextBarrierId](#barrierId) 执行 [cleanupBarrierStage](BarrierCoordinator.md#cleanupBarrierStage)。

```text
The coordinator didn't get all barrier sync requests
for barrier epoch [barrierEpoch] from [barrierId] within [timeoutInSecs] second(s).
```

可以通过 [timerTask](#timerTask) 访问这个 `TimerTask`。

---

以下情况会使用 `initTimerTask`：

* `ContextBarrierState` [处理 RequestToSync 消息](#handleRequest)时（针对收到的第一条全局同步消息，此时 [requesters](#requesters) 为空）

## messages { #messages }

[创建](#creating-instance) `ContextBarrierState` 时，会初始化 `messages` 注册表，用于保存（某个[屏障阶段尝试](#barrierId)中）全部 [numTasks](#numTasks) 个屏障任务发来的消息。

`messages` 注册表初始为空。

[处理 RequestToSync 请求](#handleRequest)时，会注册（_添加_）一条新消息。

## 处理 RequestToSync 消息 { #handleRequest }

```scala
handleRequest(
  requester: RpcCallContext,
  request: RequestToSync): Unit
```

`handleRequest` 通过 [requestMethods](#requestMethods) 注册表，确保各屏障任务发来的 [RequestToSync](RequestToSync.md) 使用相同的 [RequestMethod](RequestMethod.md)。

`handleRequest` 断言请求中的[任务数](RequestToSync.md#numTasks)等于当前的 [numTasks](#numTasks)，以确保各屏障任务报告的任务数一致。否则，`handleRequest` 会报告 `IllegalArgumentException`：

```text
Number of tasks of [barrierId] is [numTasks] from Task [taskId], previously it was [numTasks].
```

`handleRequest` 会记录如下 INFO 日志（带有 [ContextBarrierId](#barrierId) 和 [barrierEpoch](#barrierEpoch)）：

```text
Current barrier epoch for [barrierId] is [barrierEpoch].
```

对于收到的第一条同步消息（[requesters](#requesters) 为空），`handleRequest` 会[初始化 TimerTask](#initTimerTask)，并调度它在 [timeoutInSecs](BarrierCoordinator.md#timeoutInSecs) 之后执行。

!!! note "超时"
    启动 [timerTask](#timerTask) 确保同步最终有可能超时（在配置的延迟之后）。

`handleRequest` 把给定的 `requester` 注册到 [requesters](#requesters) 中。

`handleRequest` 把 [RequestToSync](RequestToSync.md) 的[消息](RequestToSync.md#message)按 [partitionId](RequestToSync.md#partitionId) 注册到 [messages](#messages) 中。

`handleRequest` 会记录如下 INFO 日志：

```text
Barrier sync epoch [barrierEpoch] from [barrierId] received update from Task taskId,
current progress: [requesters]/[numTasks].
```

### 已收到所有屏障任务的更新 { #updates-from-all-barrier-tasks-received }

在屏障同步中收到所有屏障任务的更新后（即 [requesters](#requesters) 的数量等于 [numTasks](#numTasks)），`handleRequest` 会用 [messages](#messages) 回复所有 [requesters](#requesters)。

`handleRequest` 会记录如下 INFO 日志：

```text
Barrier sync epoch [barrierEpoch] from [barrierId] received all updates from tasks,
finished successfully.
```

`handleRequest` 将 [barrierEpoch](#barrierEpoch) 加一，清空 [requesters](#requesters) 和 [requestMethods](#requestMethods)，然后执行 [cancelTimerTask](#cancelTimerTask)。

---

如果给定 [RequestToSync](RequestToSync.md) 的 [epoch](RequestToSync.md#epoch) 与当前的 [barrierEpoch](#barrierEpoch) 不同，`handleRequest` 会向给定的 `requester` 发回一条失败消息（带有 `SparkException`）：

```text
The request to sync of [barrierId] with barrier epoch [barrierEpoch] has already finished.
Maybe task [taskId] is not properly killed.
```

---

如果 [requestMethods](#requestMethods) 注册表中存在多种 [RequestMethod](RequestMethod.md)，`handleRequest` 会向 [requesters](#requesters)（包括给定的 `requester`）发回一条失败消息：

```text
Different barrier sync types found for the sync [barrierId]: [requestMethods].
Please use the same barrier sync type within a single sync.
```

`handleRequest` 执行 [clear](#clear)。

---

以下情况会使用 `handleRequest`：

* `BarrierCoordinator` [处理 RequestToSync 消息](BarrierCoordinator.md#receiveAndReply)时

## 日志 { #logging }

`ContextBarrierState` 是 [BarrierCoordinator](BarrierCoordinator.md) 的私有类，日志通过 [BarrierCoordinator](BarrierCoordinator.md#logging) 的 logger 来配置。

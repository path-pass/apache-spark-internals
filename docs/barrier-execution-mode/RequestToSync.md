---
title: RequestToSync
---

# RequestToSync RPC 消息 { #requesttosync-rpc-message }

`RequestToSync` 是一种 [BarrierCoordinatorMessage](BarrierCoordinatorMessage.md)，用来开始[全局同步](BarrierTaskContext.md#runBarrier)阶段。

executor 上的屏障任务通过 [BarrierTaskContext](BarrierTaskContext.md) 把 `RequestToSync` 发送给 driver 上的 [BarrierCoordinator](BarrierCoordinator.md)，由后者[处理](ContextBarrierState.md#handleRequest)。

 操作 | 消息 | 请求消息
-----------|---------|----------------
 [allGather](BarrierTaskContext.md#allGather) | 用户自定义消息 | [ALL_GATHER](RequestMethod.md#ALL_GATHER)
 [barrier](BarrierTaskContext.md#barrier) | _空_ | [BARRIER](RequestMethod.md#BARRIER)

## 创建实例 { #creating-instance }

创建 `RequestToSync` 需要以下参数：

* <span id="numTasks"> 任务数（_分区数_）
* <span id="stageId"> 阶段 ID
* <span id="stageAttemptId"> 阶段尝试 ID
* <span id="taskAttemptId"> 任务尝试 ID
* <span id="barrierEpoch"> [BarrierEpoch](BarrierTaskContext.md#barrierEpoch)
* <span id="partitionId"> 分区 ID
* <span id="message"> 消息
* <span id="requestMethod"> [RequestMethod](RequestMethod.md)

以下情况会创建 `RequestToSync`：

* 请求 `BarrierTaskContext` 执行[全局同步](BarrierTaskContext.md#runBarrier)时

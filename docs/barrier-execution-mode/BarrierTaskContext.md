---
title: BarrierTaskContext
---

# BarrierTaskContext &mdash; 屏障任务的 TaskContext { #barriertaskcontext-taskcontext-for-barrier-tasks }

`BarrierTaskContext` 是 [TaskContext](../scheduler/TaskContext.md) 的一种具体实现，供[屏障执行模式](index.md)下[屏障阶段](index.md#barrier-stage)中的任务使用。

## 创建实例 { #creating-instance }

创建 `BarrierTaskContext` 需要以下参数：

* <span id="taskContext"> [TaskContext](../scheduler/TaskContext.md)

以下情况会创建 `BarrierTaskContext`：

* 调用 `Task` 的 [run](../scheduler/Task.md#run) 时（且启用了 [isBarrier](../scheduler/Task.md#isBarrier) 标志）

## 屏障协调器 RPC 端点 { #barrierCoordinator }

```scala
barrierCoordinator: RpcEndpointRef
```

[创建](#creating-instance) `BarrierTaskContext` 时，会同时创建一个指向[屏障协调器 RPC 端点](BarrierCoordinator.md)的 [RpcEndpointRef](../rpc/RpcUtils.md#makeDriverRef)。

`barrierCoordinator` 用于处理 [barrier](#barrier) 和 [allGather](#allGather) 算子（通过 [runBarrier](#runBarrier)）。

## allGather { #allGather }

```scala
allGather(
  message: String): Array[String]
```

`allGather` 以给定的 `message` 和 `ALL_GATHER` 请求方法执行 [runBarrier](#runBarrier)。

??? note "公共 API 与 PySpark"
    `allGather` 是公共 API 的一部分。

    `BasePythonRunner.WriterThread`（[PySpark]({{ book.pyspark }}/runners/BasePythonRunner/)）执行 `barrierAndServe` 时会调用 `allGather`。

## barrier { #barrier }

```scala
barrier(): Unit
```

`barrier` 不携带消息，以 `BARRIER` 请求方法执行 [runBarrier](#runBarrier)。

??? note "公共 API 与 PySpark"
    `barrier` 是公共 API 的一部分。

    `BasePythonRunner.WriterThread`（[PySpark]({{ book.pyspark }}/runners/BasePythonRunner/)）执行 `barrierAndServe` 时会调用 `barrier`。

## 全局同步 { #runBarrier }

```scala
runBarrier(
  message: String,
  requestMethod: RequestMethod.Value): Array[String]
```

`runBarrier` 会记录如下 INFO 日志：

```text
Task [taskAttemptId] from Stage [stageId](Attempt [stageAttemptNumber]) has entered the global sync, current barrier epoch is [barrierEpoch].
```

`runBarrier` 会记录如下 TRACE 日志：

```text
Current callSite: [callSite]
```

`runBarrier` 安排一个 `TimerTask`（[Java]({{ java.api }}/java/util/TimerTask.html)）定时执行，每分钟记录一次如下 INFO 日志：

```text
Task [taskAttemptId] from Stage [stageId](Attempt [stageAttemptNumber]) waiting under the global sync since [startTime],
has been waiting for [duration] seconds,
current barrier epoch is [barrierEpoch].
```

`runBarrier` 请求[屏障协调器 RPC 端点](#barrierCoordinator)[发送](../rpc/RpcEndpointRef.md#askAbortable)一次 [RequestToSync](RequestToSync.md) 消息，并等待响应长达 365 天（!）（响应是所有屏障任务的应答集合）。

!!! note "等待屏障协调器响应长达 1 年"
    `runBarrier` 等待响应的时限为 1 年。

`runBarrier` 每秒检查一次响应集合是否已经到达。

`runBarrier` 将 [barrierEpoch](#barrierEpoch) 加一。

`runBarrier` 会记录如下 INFO 日志：

```text
Task [taskAttemptId] from Stage [stageId](Attempt [stageAttemptNumber]) finished global sync successfully,
waited for [duration] seconds,
current barrier epoch is [barrierEpoch].
```

最后，`runBarrier` 返回响应集合（所有屏障任务的应答）。

---

如果发生 `SparkException`，`runBarrier` 会记录如下 INFO 日志，并将该异常 *重新抛出*，使其 *沿调用链* 向上传播：

```text
Task [taskAttemptId] from Stage [stageId](Attempt [stageAttemptNumber]) failed to perform global sync,
waited for [duration] seconds,
current barrier epoch is [barrierEpoch].
```

---

以下情况会使用 `runBarrier`：

* `BarrierTaskContext` 执行 [barrier](#barrier)、[allGather](#allGather) 时

## 日志 { #logging }

为 `org.apache.spark.BarrierTaskContext` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.BarrierTaskContext.name = org.apache.spark.BarrierTaskContext
logger.BarrierTaskContext.level = all
```

参见 [日志](../spark-logging.md)。

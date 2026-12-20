# LocalSchedulerBackend { #localschedulerbackend }

`LocalSchedulerBackend` 是用于 [Spark local](index.md) 部署的 [SchedulerBackend](../scheduler/SchedulerBackend.md) 和 [ExecutorBackend](../executor/ExecutorBackend.md)。

Master URL | CPU 核总数
-----------|----------------
 `local` | 1
 `local[n]` | `n`
 `local[*]` | 本机可用的 CPU 核数
 `local[n, m]` | `n` 个 CPU 核，任务重试 `m` 次
 `local[*, m]` | 本机可用的 CPU 核数，任务重试 `m` 次

![local 模式下任务状态更新的流程](../images/LocalSchedulerBackend-LocalEndpoint-Executor-task-status-updates.png)

## 创建实例 { #creating-instance }

创建 `LocalSchedulerBackend` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="scheduler"> [TaskSchedulerImpl](../scheduler/TaskSchedulerImpl.md)
* <span id="totalCores"> CPU 核总数

以下情况会创建 `LocalSchedulerBackend`：

* 请求 `SparkContext` [创建 Spark 调度器](../SparkContext.md#createTaskScheduler)（针对 master URL `local`）时
* 从 `KubernetesClusterManager`（[Spark on Kubernetes]({{ book.spark_k8s }}/KubernetesClusterManager)）获取 `SchedulerBackend` 时

## 最大并发任务数 { #maxNumConcurrentTasks }

??? note "SchedulerBackend"

    ```scala
    maxNumConcurrentTasks(
      rp: ResourceProfile): Int
    ```

    `maxNumConcurrentTasks` 是 [SchedulerBackend](../scheduler/SchedulerBackend.md#maxNumConcurrentTasks) 抽象的一部分。

`maxNumConcurrentTasks` 根据给定的 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md)（以及本 [SparkConf](#conf)）[计算每个任务的 CPU 核数](../stage-level-scheduling/ResourceProfile.md#getTaskCpusOrDefaultForProfile)。

最终，`maxNumConcurrentTasks` 等于可用的 [CPU 核总数](#totalCores)除以每个任务的 CPU 核数。

## 日志 { #logging }

为 `org.apache.spark.scheduler.local.LocalSchedulerBackend` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.LocalSchedulerBackend.name = org.apache.spark.scheduler.local.LocalSchedulerBackend
logger.LocalSchedulerBackend.level = all
```

参见[日志](../spark-logging.md)。

<!---
## Review Me

While being [created](#creating-instance), LocalSchedulerBackend requests the LauncherBackend to [connect](LauncherBackend.md#connect).

When an executor sends task status updates (using `ExecutorBackend.statusUpdate`), they are passed along as StatusUpdate to [LocalEndpoint](LocalEndpoint.md).

<span id="appId"></span>

<span id="applicationId"></span>
When requested for the [applicationId](../scheduler/SchedulerBackend.md#applicationId), LocalSchedulerBackend uses *local-[currentTimeMillis]*.

<span id="maxNumConcurrentTasks"></span>
When requested for the [maxNumConcurrentTasks](../scheduler/SchedulerBackend.md#maxNumConcurrentTasks), LocalSchedulerBackend simply divides the [total number of CPU cores](#totalCores) by [spark.task.cpus](../scheduler/TaskSchedulerImpl.md#CPUS_PER_TASK) configuration (default: `1`).

<span id="defaultParallelism"></span>
When requested for the [defaultParallelism](../scheduler/SchedulerBackend.md#defaultParallelism), LocalSchedulerBackend uses [spark.default.parallelism](../configuration-properties.md) configuration (if defined) or the [total number of CPU cores](#totalCores).

<span id="userClassPath"></span>
When [created](#creating-instance), LocalSchedulerBackend uses the [spark.executor.extraClassPath](../configuration-properties.md) configuration property (in the given [SparkConf](#conf)) for the *user-defined class path for executors* that is used exclusively when LocalSchedulerBackend is requested to start (and creates a [LocalEndpoint](LocalEndpoint.md) that in turn uses it to create the one [Executor](LocalEndpoint.md#executor)).

<span id="internal-registries"></span>

**LocalSchedulerBackend's Internal Properties (e.g. Registries, Counters and Flags)**

<table markdown="1">
<tr markdown="1">
<th markdown="span">Name</th>
<th markdown="span">Description</th>
</tr>
<tr markdown="1">
<td markdown="block">

localEndpoint

</td>
<td markdown="block">

<span id="localEndpoint"></span> [RpcEndpointRef](../rpc/RpcEndpointRef.md) to *LocalSchedulerBackendEndpoint* RPC endpoint (that is [LocalEndpoint](LocalEndpoint.md) which LocalSchedulerBackend registers when started)

Used when LocalSchedulerBackend is requested for the following:

* reviveOffers (and sends a [ReviveOffers](LocalEndpoint.md#ReviveOffers) one-way asynchronous message)

* killTask (and sends a [KillTask](LocalEndpoint.md#KillTask) one-way asynchronous message)

* statusUpdate (and sends a [StatusUpdate](LocalEndpoint.md#StatusUpdate) one-way asynchronous message)

* stop (and sends a [StopExecutor](LocalEndpoint.md#StopExecutor) asynchronous message)

</td>
</tr>
<tr markdown="1">
<td markdown="block">

launcherBackend

</td>
<td markdown="block">

<span id="launcherBackend"></span> [LauncherBackend](LauncherBackend.md)

Used when LocalSchedulerBackend is [created](#creating-instance), started and stopped

</td>
</tr>
<tr markdown="1">
<td markdown="block">

listenerBus

</td>
<td markdown="block">

<span id="listenerBus"></span> [LiveListenerBus](../scheduler/LiveListenerBus.md) that is used exclusively when LocalSchedulerBackend is requested to start

</td>
</tr>
</table>

## Starting Scheduling Backend -- `start` Method { #start }

```scala
start(): Unit
```

!!! note

    `start` is part of the [SchedulerBackend Contract](../scheduler/SchedulerBackend.md#start) to start the scheduling backend.

`start` requests the `SparkEnv` object for the current [RpcEnv](../SparkEnv.md#rpcEnv).

`start` then creates a [LocalEndpoint](LocalEndpoint.md) and requests the `RpcEnv` to [register it](../rpc/RpcEnv.md#setupEndpoint) as *LocalSchedulerBackendEndpoint* RPC endpoint.

`start` requests the LiveListenerBus to [post](../scheduler/LiveListenerBus.md#post) a [SparkListenerExecutorAdded](../SparkListener.md) event.

In the end, `start` requests the LauncherBackend to [setAppId](LauncherBackend.md#setAppId) as the appId and [setState](LauncherBackend.md#setState) as `RUNNING`.

## User-Defined Class Path for Executors -- `getUserClasspath` Method { #getUserClasspath }

```scala
getUserClasspath(conf: SparkConf): Seq[URL]
```

`getUserClasspath` simply requests the given `SparkConf` for the [spark.executor.extraClassPath](../configuration-properties.md) configuration property and converts the entries (separated by the system-dependent path separator) to URLs.

!!! note

    `getUserClasspath` is used exclusively when LocalSchedulerBackend is created.
    -->

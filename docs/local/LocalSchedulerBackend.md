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

While being <<creating-instance, created>>, LocalSchedulerBackend requests the <<launcherBackend, LauncherBackend>> to <<../spark-LauncherBackend.md#connect, connect>>.

When an executor sends task status updates (using `ExecutorBackend.statusUpdate`), they are passed along as <<messages, StatusUpdate>> to <<spark-LocalEndpoint.md#, LocalEndpoint>>.

[[appId]]
[[applicationId]]
When requested for the <<../SchedulerBackend.md#applicationId, applicationId>>, LocalSchedulerBackend uses *local-[currentTimeMillis]*.

[[maxNumConcurrentTasks]]
When requested for the <<../SchedulerBackend.md#maxNumConcurrentTasks, maxNumConcurrentTasks>>, LocalSchedulerBackend simply divides the <<totalCores, total number of CPU cores>> by scheduler:TaskSchedulerImpl.md#CPUS_PER_TASK[spark.task.cpus] configuration (default: `1`).

[[defaultParallelism]]
When requested for the <<../SchedulerBackend.md#defaultParallelism, defaultParallelism>>, LocalSchedulerBackend uses <<../configuration-properties.md#spark.default.parallelism, spark.default.parallelism>> configuration (if defined) or the <<totalCores, total number of CPU cores>>.

[[userClassPath]]
When <<creating-instance, created>>, LocalSchedulerBackend <<getUserClasspath, uses>> the <<../configuration-properties.md#spark.executor.extraClassPath, spark.executor.extraClassPath>> configuration property (in the given <<conf, SparkConf>>) for the *user-defined class path for executors* that is used exclusively when LocalSchedulerBackend is requested to <<start, start>> (and creates a <<spark-LocalEndpoint.md#, LocalEndpoint>> that in turn uses it to create the one <<spark-LocalEndpoint.md#executor, Executor>>).

[[internal-registries]]
.LocalSchedulerBackend's Internal Properties (e.g. Registries, Counters and Flags)
[cols="1m,3",options="header",width="100%"]
|===
| Name
| Description

| localEndpoint
a| [[localEndpoint]] rpc:RpcEndpointRef.md[RpcEndpointRef] to *LocalSchedulerBackendEndpoint* RPC endpoint (that is <<spark-LocalEndpoint.md#, LocalEndpoint>> which LocalSchedulerBackend registers when <<start, started>>)

Used when LocalSchedulerBackend is requested for the following:

* <<reviveOffers, reviveOffers>> (and sends a <<spark-LocalEndpoint.md#ReviveOffers, ReviveOffers>> one-way asynchronous message)

* <<killTask, killTask>> (and sends a <<spark-LocalEndpoint.md#KillTask, KillTask>> one-way asynchronous message)

* <<statusUpdate, statusUpdate>> (and sends a <<spark-LocalEndpoint.md#StatusUpdate, StatusUpdate>> one-way asynchronous message)

* <<stop, stop>> (and sends a <<spark-LocalEndpoint.md#StopExecutor, StopExecutor>> asynchronous message)

| launcherBackend
a| [[launcherBackend]] <<../spark-LauncherBackend.md#, LauncherBackend>>

Used when LocalSchedulerBackend is <<creating-instance, created>>, <<start, started>> and <<stop, stopped>>

| listenerBus
a| [[listenerBus]] scheduler:LiveListenerBus.md[] that is used exclusively when LocalSchedulerBackend is requested to <<start, start>>

|===

== [[start]] Starting Scheduling Backend -- `start` Method

[source, scala]
----
start(): Unit
----

NOTE: `start` is part of the <<../SchedulerBackend.md#start, SchedulerBackend Contract>> to start the scheduling backend.

`start` requests the `SparkEnv` object for the current core:SparkEnv.md#rpcEnv[RpcEnv].

`start` then creates a <<spark-LocalEndpoint.md#, LocalEndpoint>> and requests the `RpcEnv` to rpc:RpcEnv.md#setupEndpoint[register it] as *LocalSchedulerBackendEndpoint* RPC endpoint.

`start` requests the <<listenerBus, LiveListenerBus>> to scheduler:LiveListenerBus.md#post[post] a SparkListener.md#SparkListenerExecutorAdded[SparkListenerExecutorAdded] event.

In the end, `start` requests the <<launcherBackend, LauncherBackend>> to <<../spark-LauncherBackend.md#setAppId, setAppId>> as the <<appId, appId>> and <<../spark-LauncherBackend.md#setState, setState>> as `RUNNING`.

== [[getUserClasspath]] User-Defined Class Path for Executors -- `getUserClasspath` Method

[source, scala]
----
getUserClasspath(conf: SparkConf): Seq[URL]
----

`getUserClasspath` simply requests the given `SparkConf` for the <<../configuration-properties.md#spark.executor.extraClassPath, spark.executor.extraClassPath>> configuration property and converts the entries (separated by the system-dependent path separator) to URLs.

NOTE: `getUserClasspath` is used exclusively when LocalSchedulerBackend is <<userClassPath, created>>.
-->

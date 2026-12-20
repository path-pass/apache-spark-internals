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

`maxNumConcurrentTasks` 根据给定的 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md)（以及本 [SparkConf](#conf)）[计算每个任务的 CPU 核数](../stage-level-scheduling/ResourceProfile.md)。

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
## 待审校

[创建](#creating-instance)过程中，LocalSchedulerBackend 会调用 LauncherBackend 的 [connect](LauncherBackend.md#connect) 方法。

executor 发送任务状态更新时（使用 `ExecutorBackend.statusUpdate`），这些更新会以 StatusUpdate 的形式转发给 [LocalEndpoint](LocalEndpoint.md)。

<span id="appId"></span>

<span id="applicationId"></span>
调用 LocalSchedulerBackend 的 [applicationId](../scheduler/SchedulerBackend.md#applicationId) 时，它 使用 *local-[currentTimeMillis]*。

<span id="maxNumConcurrentTasks"></span>
调用 LocalSchedulerBackend 的 [maxNumConcurrentTasks](../scheduler/SchedulerBackend.md#maxNumConcurrentTasks) 时，它只是用 [CPU 核总数](#totalCores)除以配置 [spark.task.cpus](../scheduler/TaskSchedulerImpl.md#CPUS_PER_TASK)（默认值：`1`）。

<span id="defaultParallelism"></span>
调用 LocalSchedulerBackend 的 [defaultParallelism](../scheduler/SchedulerBackend.md#defaultParallelism) 时，它使用配置 [spark.default.parallelism](../configuration-properties.md)（如果已定义），否则使用 [CPU 核总数](#totalCores)。

<span id="userClassPath"></span>
[创建](#creating-instance) LocalSchedulerBackend 时，会使用给定 [SparkConf](#conf) 中的配置属性 [spark.executor.extraClassPath](../configuration-properties.md) 作为 *executor 的用户自定义类路径*。只有在启动 LocalSchedulerBackend 时才会用到它：启动时会创建一个 [LocalEndpoint](LocalEndpoint.md)，后者再用它创建唯一的 [Executor](LocalEndpoint.md#executor)。

<span id="internal-registries"></span>

**LocalSchedulerBackend 的内部属性（注册表、计数器和标志等）**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

localEndpoint

</td>
<td markdown="block">

<span id="localEndpoint"></span> 指向 RPC 端点 *LocalSchedulerBackendEndpoint* 的 [RpcEndpointRef](../rpc/RpcEndpointRef.md)（即 LocalSchedulerBackend 启动时注册的 [LocalEndpoint](LocalEndpoint.md)）

调用 LocalSchedulerBackend 的以下方法时使用：

* reviveOffers（并发送单向异步消息 [ReviveOffers](LocalEndpoint.md#ReviveOffers)）

* killTask（并发送单向异步消息 [KillTask](LocalEndpoint.md#KillTask)）

* statusUpdate（并发送单向异步消息 [StatusUpdate](LocalEndpoint.md#StatusUpdate)）

* stop（并发送异步消息 [StopExecutor](LocalEndpoint.md#StopExecutor)）

</td>
</tr>
<tr markdown="1">
<td markdown="block">

launcherBackend

</td>
<td markdown="block">

<span id="launcherBackend"></span> [LauncherBackend](LauncherBackend.md)

[创建](#creating-instance)、启动和停止 LocalSchedulerBackend 时使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

listenerBus

</td>
<td markdown="block">

<span id="listenerBus"></span> [LiveListenerBus](../scheduler/LiveListenerBus.md)，只在启动 LocalSchedulerBackend 时使用

</td>
</tr>
</table>

## 启动调度后端：方法 `start` { #start }

```scala
start(): Unit
```

!!! note

    `start` 是 [SchedulerBackend 契约](../scheduler/SchedulerBackend.md#start)的一部分，用于启动调度后端。

`start` 从 `SparkEnv` 对象获取当前的 [RpcEnv](../SparkEnv.md#rpcEnv)。

然后，`start` 创建一个 [LocalEndpoint](LocalEndpoint.md)，并请求该 `RpcEnv` 把它[注册](../rpc/RpcEnv.md#setupEndpoint)为 RPC 端点 *LocalSchedulerBackendEndpoint*。

`start` 调用 LiveListenerBus 的 [post](../scheduler/LiveListenerBus.md#post) 方法发布一个 [SparkListenerExecutorAdded](../SparkListener.md) 事件。

最后，`start` 调用 LauncherBackend 的 [setAppId](LauncherBackend.md#setAppId) 方法，将应用程序 ID 设为 appId，再调用 [setState](LauncherBackend.md#setState) 方法将状态设为 `RUNNING`。

## executor 的用户自定义类路径：方法 `getUserClasspath` { #getUserClasspath }

```scala
getUserClasspath(conf: SparkConf): Seq[URL]
```

`getUserClasspath` 只是从给定的 `SparkConf` 获取配置属性 [spark.executor.extraClassPath](../configuration-properties.md)，并把其中的条目（以系统相关的路径分隔符分隔）转换为 URL。

!!! note

    只有在创建 LocalSchedulerBackend 时才会使用 `getUserClasspath`。
    -->

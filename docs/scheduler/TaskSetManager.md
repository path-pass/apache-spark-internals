# TaskSetManager { #tasksetmanager }

`TaskSetManager` 是一种 [Schedulable](Schedulable.md)，负责管理 [TaskSet](#taskSet) 中任务的调度。

<figure markdown>
  ![TaskSetManager](../images/TaskSetManager-TaskSchedulerImpl-TaskSet.png)
</figure>

## 创建实例 { #creating-instance }

创建 `TaskSetManager` 需要以下参数：

* <span id="sched"> [TaskSchedulerImpl](TaskSchedulerImpl.md)
* <span id="taskSet"> [TaskSet](TaskSet.md)
* [任务失败次数](#maxTaskFailures)
* <span id="healthTracker"> `HealthTracker`
* <span id="clock"> `Clock`

以下情况会创建 `TaskSetManager`：

* 请求 `TaskSchedulerImpl` [创建 TaskSetManager](TaskSchedulerImpl.md#createTaskSetManager)时

---

创建过程中，`TaskSetManager` [从 `MapOutputTracker` 获取当前 epoch](MapOutputTracker.md)，并把它设置到任务集中的所有任务上。

!!! note
    `TaskSetManager` 通过 [TaskSchedulerImpl](#sched) [访问当前的 `MapOutputTracker`](TaskSchedulerImpl.md)。

`TaskSetManager` 会记录如下 DEBUG 日志：

```text
Epoch for [taskSet]: [epoch]
```

`TaskSetManager` 按分区编号从大到小的顺序，把任务添加为待执行任务。

### 任务失败次数 { #maxTaskFailures }

传给 `TaskSetManager` 的 `maxTaskFailures` 表示单个任务的失败次数上限。达到该上限时，就会中止整个 [TaskSet](#taskSet)。

Master URL | 任务失败次数
-----------|------
 `local` | 1
 local-with-retries | `maxFailures`
 `local-cluster` | [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures)
 集群管理器 | [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures)

## isBarrier { #isBarrier }

```scala
isBarrier: Boolean
```

如果该 `TaskSetManager` 是为包含[屏障任务](Task.md#isBarrier)的 [TaskSet](#taskSet) 创建的，`isBarrier` 就会启用（`true`）。

---

以下情况会使用 `isBarrier`：

* 调用 `TaskSchedulerImpl` 的 [resourceOfferSingleTaskSet](TaskSchedulerImpl.md#resourceOfferSingleTaskSet) 和 [resourceOffers](TaskSchedulerImpl.md#resourceOffers) 时
* 调用 `TaskSetManager` 的 [resourceOffer](#resourceOffer)、checkSpeculatableTasks 和 [getLocalityWait](#getLocalityWait) 时

## resourceOffer { #resourceOffer }

```scala
resourceOffer(
  execId: String,
  host: String,
  maxLocality: TaskLocality.TaskLocality,
  taskCpus: Int = sched.CPUS_PER_TASK,
  taskResourceAssignments: Map[String, ResourceInformation] = Map.empty): (Option[TaskDescription], Boolean, Int)
```

如果给定的 `TaskLocality` 不是 `NO_PREF`，`resourceOffer` 会确定允许的本地性级别。

`resourceOffer` 针对给定的 `execId`、`host` 和允许的本地性级别执行 dequeueTask，结果可能得到一个 [TaskDescription](TaskDescription.md)，也可能得不到。

最后，`resourceOffer` 返回 `TaskDescription`、`hasScheduleDelayReject`，以及取出的任务的索引（如果有）。

---

如果该 `TaskSetManager` 的 isZombie 为真，或者应忽略（即 _排除_）来自给定 `host` 或 `execId` 的 offer，`resourceOffer` 就返回元组 `(None, false, -1)`。

---

以下情况会使用 `resourceOffer`：

* 调用 `TaskSchedulerImpl` 的 [resourceOfferSingleTaskSet](TaskSchedulerImpl.md#resourceOfferSingleTaskSet) 时

## 本地性等待 { #getLocalityWait }

```scala
getLocalityWait(
  level: TaskLocality.TaskLocality): Long
```

如果 legacyLocalityWaitReset 和 [isBarrier](#isBarrier) 标志都已启用，`getLocalityWait` 为 `0`。

`getLocalityWait` 根据给定的 `TaskLocality.TaskLocality` 确定本地性等待时长。

TaskLocality | 配置属性
-------------|-----------------------
 `PROCESS_LOCAL` | [spark.locality.wait.process](../configuration-properties.md#LOCALITY_WAIT_PROCESS)
 `NODE_LOCAL` | [spark.locality.wait.node](../configuration-properties.md#LOCALITY_WAIT_NODE)
 `RACK_LOCAL` | [spark.locality.wait.rack](../configuration-properties.md#LOCALITY_WAIT_RACK)

如果没有确定该值，`getLocalityWait` 默认为 `0`。

!!! note
    任务的本地性级别为 `NO_PREF` 或 `ANY` 时，无需等待。

---

以下情况会使用 `getLocalityWait`：

* 创建 `TaskSetManager` 以及它[重新计算本地性偏好](#recomputeLocality)时

## spark.driver.maxResultSize { #maxResultSize }

`TaskSetManager` 使用配置属性 [spark.driver.maxResultSize](../configuration-properties.md#spark.driver.maxResultSize) 检查是否有足够内存容纳更多任务结果。

## 重新计算任务本地性偏好 { #recomputeLocality }

```java
recomputeLocality(): Unit
```

如果处于僵尸状态，`recomputeLocality` 什么也不做。

`recomputeLocality` 重新计算内部字段 myLocalityLevels、localityWaits 和 currentLocalityIndex。

`recomputeLocality` [为已调度的任务计算本地性级别](#computeValidLocalityLevels)，并把结果保存到内部字段 myLocalityLevels 中。

`recomputeLocality` 为 myLocalityLevels 中的每个本地性级别[确定本地性等待时长](#getLocalityWait)，以此计算 localityWaits。

`recomputeLocality` 以之前的本地性级别调用 getLocalityIndex，以此计算 currentLocalityIndex。如果当前本地性索引大于之前的值，`recomputeLocality` 会重新计算 currentLocalityIndex。

---

以下情况会使用 `recomputeLocality`：

* `TaskSetManager` 收到 executor 状态变化的通知时，即 executor 丢失、下线或[新增](#executorAdded)

## 僵尸状态 { #zombie }

当任务集中的所有任务都已成功完成（无论任务尝试了多少次），或者任务集已被中止时，`TaskSetManager` 就处于 **僵尸** 状态。

处于僵尸状态时，`TaskSetManager` 不能启动新任务，在响应 [resourceOffers](#resourceOffer) 时也不会返回任何 `TaskDescription`。

`TaskSetManager` 会一直处于僵尸状态，直到所有任务都运行结束，以便继续跟踪和统计正在运行的任务。

## 为已调度的任务计算本地性级别 { #computeValidLocalityLevels }

```scala
computeValidLocalityLevels(): Array[TaskLocality.TaskLocality]
```

`computeValidLocalityLevels` 为已按本地性级别注册到相应注册表中的任务计算有效的本地性级别。

!!! note
    [TaskLocality](TaskSchedulerImpl.md) 是任务的本地性偏好，其取值按本地性从高到低依次为 `PROCESS_LOCAL`、`NODE_LOCAL`、`NO_PREF`、`RACK_LOCAL` 和 `ANY`。

对于注册表 pendingTasks 中的每个待执行任务，`computeValidLocalityLevels` 向 [TaskSchedulerImpl](#sched) 查询可接受的 `TaskLocality`：

* 对于每个 executor，`computeValidLocalityLevels` 调用 [TaskSchedulerImpl](#sched) 的 [isExecutorAlive](TaskSchedulerImpl.md)，并添加 `PROCESS_LOCAL`
* 对于每个主机，`computeValidLocalityLevels` 调用 [TaskSchedulerImpl](#sched) 的 [hasExecutorsAliveOnHost](TaskSchedulerImpl.md)，并添加 `NODE_LOCAL`
* 对于没有本地性偏好的待执行任务，`computeValidLocalityLevels` 添加 `NO_PREF`
* 对于每个机架，`computeValidLocalityLevels` 调用 [TaskSchedulerImpl](#sched) 的 [hasHostAliveOnRack](TaskSchedulerImpl.md)，并添加 `RACK_LOCAL`

`computeValidLocalityLevels` 总会注册 `ANY` 任务本地性级别。

最后，`computeValidLocalityLevels` 会记录如下 DEBUG 日志：

```text
Valid locality levels for [taskSet]: [comma-separated levels]
```

---

以下情况会使用 `computeValidLocalityLevels`：

* 创建 `TaskSetManager` 以及调用它的 [recomputeLocality](#recomputeLocality) 时

## executorAdded { #executorAdded }

```scala
executorAdded(): Unit
```

`executorAdded` 执行 [recomputeLocality](#recomputeLocality)。

---

以下情况会使用 `executorAdded`：

* 请求 `TaskSchedulerImpl` [处理资源 offer](TaskSchedulerImpl.md#resourceOffers)时

## prepareLaunchingTask { #prepareLaunchingTask }

```scala
prepareLaunchingTask(
  execId: String,
  host: String,
  index: Int,
  taskLocality: TaskLocality.Value,
  speculative: Boolean,
  taskCpus: Int,
  taskResourceAssignments: Map[String, ResourceInformation],
  launchTime: Long): TaskDescription
```

??? note "taskResourceAssignments"
    `taskResourceAssignments` 是传给 [resourceOffer](#resourceOffer) 的资源。

`prepareLaunchingTask`……FIXME

---

以下情况会使用 `prepareLaunchingTask`：

* 调用 `TaskSchedulerImpl` 的 [resourceOffers](TaskSchedulerImpl.md#resourceOffers) 时
* 调用 `TaskSetManager` 的 resourceOffers 时

## 序列化任务大小阈值 { #TASK_SIZE_TO_WARN_KIB }

`TaskSetManager` 对象定义了 `TASK_SIZE_TO_WARN_KIB` 值作为阈值：如果任何阶段包含序列化后大小超过 `1000` kB 的任务，就向用户发出警告。

### DAGScheduler { #TASK_SIZE_TO_WARN_KIB-DAGScheduler }

调用 `DAGScheduler` 的 [submitMissingTasks](DAGScheduler.md#submitMissingTasks) 时，它可能会记录如下 WARN 日志：

```text
Broadcasting large task binary with size [taskBinaryBytes] [siByteSuffix]
```

### TaskSetManager { #TASK_SIZE_TO_WARN_KIB-TaskSetManager }

调用 `TaskSetManager` 的 [prepareLaunchingTask](#prepareLaunchingTask) 时，它可能会记录如下 WARN 日志：

```text
Stage [stageId] contains a task of very large size ([serializedTask] KiB).
The maximum recommended task size is 1000 KiB.
```

## 演示 { #demo }

为 `org.apache.spark.scheduler.TaskSchedulerImpl`（YARN 下为 `org.apache.spark.scheduler.cluster.YarnScheduler`）和 `org.apache.spark.scheduler.TaskSetManager` 启用 `DEBUG` 日志级别，然后执行下面这个包含两个阶段的作业，即可查看它们底层的内部运作。

建议使用集群管理器，因为它能提供更多任务本地性级别供选择，YARN 还支持机架本地性。

```console
$ ./bin/spark-shell \
    --master yarn \
    --conf spark.ui.showConsoleProgress=false

// Keep # partitions low to keep # messages low

scala> sc.parallelize(0 to 9, 3).groupBy(_ % 3).count
INFO YarnScheduler: Adding task set 0.0 with 3 tasks
DEBUG TaskSetManager: Epoch for TaskSet 0.0: 0
DEBUG TaskSetManager: Valid locality levels for TaskSet 0.0: NO_PREF, ANY
DEBUG YarnScheduler: parentName: , name: TaskSet_0.0, runningTasks: 0
INFO TaskSetManager: Starting task 0.0 in stage 0.0 (TID 0, 10.0.2.87, executor 1, partition 0, PROCESS_LOCAL, 7541 bytes)
INFO TaskSetManager: Starting task 1.0 in stage 0.0 (TID 1, 10.0.2.87, executor 2, partition 1, PROCESS_LOCAL, 7541 bytes)
DEBUG YarnScheduler: parentName: , name: TaskSet_0.0, runningTasks: 1
INFO TaskSetManager: Starting task 2.0 in stage 0.0 (TID 2, 10.0.2.87, executor 1, partition 2, PROCESS_LOCAL, 7598 bytes)
DEBUG YarnScheduler: parentName: , name: TaskSet_0.0, runningTasks: 1
DEBUG TaskSetManager: No tasks for locality level NO_PREF, so moving to locality level ANY
INFO TaskSetManager: Finished task 0.0 in stage 0.0 (TID 0) in 518 ms on 10.0.2.87 (executor 1) (1/3)
INFO TaskSetManager: Finished task 1.0 in stage 0.0 (TID 1) in 512 ms on 10.0.2.87 (executor 2) (2/3)
DEBUG YarnScheduler: parentName: , name: TaskSet_0.0, runningTasks: 0
INFO TaskSetManager: Finished task 2.0 in stage 0.0 (TID 2) in 51 ms on 10.0.2.87 (executor 1) (3/3)
INFO YarnScheduler: Removed TaskSet 0.0, whose tasks have all completed, from pool
INFO YarnScheduler: Adding task set 1.0 with 3 tasks
DEBUG TaskSetManager: Epoch for TaskSet 1.0: 1
DEBUG TaskSetManager: Valid locality levels for TaskSet 1.0: NODE_LOCAL, RACK_LOCAL, ANY
DEBUG YarnScheduler: parentName: , name: TaskSet_1.0, runningTasks: 0
INFO TaskSetManager: Starting task 0.0 in stage 1.0 (TID 3, 10.0.2.87, executor 2, partition 0, NODE_LOCAL, 7348 bytes)
INFO TaskSetManager: Starting task 1.0 in stage 1.0 (TID 4, 10.0.2.87, executor 1, partition 1, NODE_LOCAL, 7348 bytes)
DEBUG YarnScheduler: parentName: , name: TaskSet_1.0, runningTasks: 1
INFO TaskSetManager: Starting task 2.0 in stage 1.0 (TID 5, 10.0.2.87, executor 1, partition 2, NODE_LOCAL, 7348 bytes)
INFO TaskSetManager: Finished task 1.0 in stage 1.0 (TID 4) in 130 ms on 10.0.2.87 (executor 1) (1/3)
DEBUG YarnScheduler: parentName: , name: TaskSet_1.0, runningTasks: 1
DEBUG TaskSetManager: No tasks for locality level NODE_LOCAL, so moving to locality level RACK_LOCAL
DEBUG TaskSetManager: No tasks for locality level RACK_LOCAL, so moving to locality level ANY
INFO TaskSetManager: Finished task 0.0 in stage 1.0 (TID 3) in 133 ms on 10.0.2.87 (executor 2) (2/3)
DEBUG YarnScheduler: parentName: , name: TaskSet_1.0, runningTasks: 0
INFO TaskSetManager: Finished task 2.0 in stage 1.0 (TID 5) in 21 ms on 10.0.2.87 (executor 1) (3/3)
INFO YarnScheduler: Removed TaskSet 1.0, whose tasks have all completed, from pool
res0: Long = 3
```

## 日志 { #logging }

为 `org.apache.spark.scheduler.TaskSetManager` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.scheduler.TaskSetManager=ALL
```

参见[日志](../spark-logging.md)。

<!---
## 待审校

只有在调用 `TaskSchedulerImpl` 的 [createTaskSetManager](TaskSchedulerImpl.md#createTaskSetManager) 时（为给定的 `TaskSet` 提交任务时），才会[创建](#creating-instance) `TaskSetManager`。

以给定的 [TaskSet](#taskSet) [创建](#creating-instance) `TaskSetManager` 时，它会把所有任务登记为待执行。

（它所管理的 `TaskSet` 中的）任务结束时，无论成功还是失败（任务执行失败或 executor 丢失），`TaskSetManager` 都会收到通知。

`TaskSetManager` 使用 [maxTaskFailures](#maxTaskFailures) 控制单个任务的失败次数上限，达到上限时就会中止整个 `TaskSet`。它可以取以下值：

* [`local` 运行模式](../local/index.md)下为 `1`
* [Spark local-with-retries](../local/index.md#local-with-retries)（即 `local[N, maxFailures]`）下为 `maxFailures`
* [Spark local-cluster](../local/index.md) 和 Spark 集群模式（使用 Spark Standalone、Mesos 和 YARN）下为配置属性 [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures)

`TaskSetManager` 的职责包括：

* 调度任务集中的任务
* 失败时重试任务
* 通过延迟调度实现本地性感知调度

<span id="internal-registries"></span>

**TaskSetManager 的内部属性（注册表、计数器和标志等）**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="allPendingTasks"></span> `allPendingTasks`

</td>
<td markdown="block">

所有待执行任务的索引（不论其本地性偏好）。

`TaskSetManager` （按首选位置）把某个任务登记为待执行时，会加入该任务的索引。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="calculatedTasks"></span> `calculatedTasks`

</td>
<td markdown="block">

已经执行完成的任务数。

[创建 `TaskSetManager`](#creating-instance) 时从 `0` 开始，只有在 `TaskSetManager` 检查到有足够内存拉取任务结果时才会递增。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="copiesRunning"></span> `copiesRunning`

</td>
<td markdown="block">

每个任务（以其在任务集中的索引标识）当前正在运行的副本数。

[（针对给定的资源 offer）找到要执行的任务](#resourceOffer)或检查可推测执行的任务时，任务副本数会增加；任务失败，或在未使用外部 shuffle 服务的 shuffle map 阶段发生 executor 丢失时，任务副本数会减少。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="currentLocalityIndex"></span> `currentLocalityIndex`

</td>
<td markdown="block">

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="epoch"></span> `epoch`

</td>
<td markdown="block">

当前的 [map 输出跟踪器 epoch](MapOutputTracker.md)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="failedExecutors"></span> `failedExecutors`

</td>
<td markdown="block">

以失败任务的 [TaskInfo](TaskInfo.md) 索引为键、以 executor ID 和失败时间为值的查找表。

在 handleFailedTask 中使用。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="myLocalityLevels"></span> `myLocalityLevels`

</td>
<td markdown="block">

[TaskSet](#taskSet) 中待执行任务的 [`TaskLocality` 本地性偏好](TaskSchedulerImpl.md#TaskLocality)，范围从 `PROCESS_LOCAL`，经 `NODE_LOCAL`、`NO_PREF` 和 `RACK_LOCAL`，到 `ANY`。

!!! note

    `myLocalityLevels` 可能只包含全部可用 `TaskLocality` 偏好中的几种，其中 `ANY` 是必有的任务本地性偏好。

[创建 `TaskSetManager`](#creating-instance) 时立即[设置](#computeValidLocalityLevels)。

每当 executor 状态发生变化时[重新计算](#recomputeLocality)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="numFailures"></span> `numFailures`

</td>
<td markdown="block">

每个任务的失败次数数组。

`TaskSetManager` 处理任务失败时递增，并立即检查是否超过[可接受的任务失败次数](#maxTaskFailures)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="numTasks"></span> `numTasks`

</td>
<td markdown="block">

要计算的任务数。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="pendingTasksForExecutor"></span> `pendingTasksForExecutor`

</td>
<td markdown="block">

每个 executor 上待执行任务的索引的查找表。

`TaskSetManager` （按首选位置）把某个任务登记为待执行（且位置是 `ExecutorCacheTaskLocation` 或 `HDFSCacheTaskLocation`）时，会加入该任务的索引和 executor。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="pendingTasksForHost"></span> `pendingTasksForHost`

</td>
<td markdown="block">

每台主机上待执行任务的索引的查找表。

`TaskSetManager` （按首选位置）把某个任务登记为待执行时，会加入该任务的索引和主机。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="pendingTasksForRack"></span> `pendingTasksForRack`

</td>
<td markdown="block">

每个机架上待执行任务的索引的查找表。

`TaskSetManager` （按首选位置）把某个任务登记为待执行时，会加入该任务的索引和机架。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="pendingTasksWithNoPrefs"></span> `pendingTasksWithNoPrefs`

</td>
<td markdown="block">

没有位置偏好的待执行任务的索引的查找表。

`TaskSetManager` （按首选位置）把某个任务登记为待执行时，会加入该任务的索引。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="runningTasksSet"></span> `runningTasksSet`

</td>
<td markdown="block">

`TaskSetManager` 管理的正在运行的任务的集合。

用于实现 runningTasks（它只是 `runningTasksSet` 的大小，但每个 [Schedulable](Schedulable.md#contract) 都必须提供）。登记正在运行的任务时，`runningTasksSet` 会扩大；注销正在运行的任务时会缩小。

在 [`TaskSchedulerImpl` 中用于取消任务](TaskSchedulerImpl.md#cancelTasks)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="stageId"></span> `stageId`

</td>
<td markdown="block">

`TaskSetManager` 所服务的阶段的 ID。

[创建 `TaskSetManager`](#creating-instance) 时设置。

!!! note

    `stageId` 是 [Schedulable 契约](Schedulable.md#contract)的一部分。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="successful"></span> `successful`

</td>
<td markdown="block">

任务的状态（每个任务一个布尔标志，即 `true` 或 `false`）。

[创建 `TaskSetManager`](#creating-instance) 时，所有任务的标志都处于关闭状态，即 `false`。

任务成功完成或失败结束时，其标志都会打开，即 `true`。

只有 `ShuffleMapTask` 任务在其 executor 丢失时，才会显式关闭标志。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="taskAttempts"></span> `taskAttempts`

</td>
<td markdown="block">

按任务记录每次任务尝试的 [TaskInfo](TaskInfo.md) 的注册表。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="taskInfos"></span> `taskInfos`

</td>
<td markdown="block">

按任务 ID 记录 [TaskInfo](TaskInfo.md) 的注册表。

`TaskSetManager` [（针对给定的资源 offer）找到要执行的任务](#resourceOffer)时，会加入该任务（ID）及对应的 `TaskInfo`。

!!! note

    这些条目 _似乎_ 会一直保留，即永远不会被移除（可能是因为 `TaskSetManager` 是短生命周期的实体，不需要维护开销）。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="tasks"></span> `tasks`

</td>
<td markdown="block">

要调度执行的 [Task](Task.md) 的查找表（按分区 ID）。

!!! note

    这些任务都属于[创建 `TaskSetManager`](#creating-instance) 时给定的同一个 [TaskSet](#taskSet)（它实际上代表一个 [Stage](Stage.md)）。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="tasksSuccessful"></span> `tasksSuccessful`

</td>
<td markdown="block">

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="totalResultSize"></span> `totalResultSize`

</td>
<td markdown="block">

所有已结束任务的结果的当前总大小。

[创建 `TaskSetManager`](#creating-instance) 时从 `0` 开始。

只有在 `TaskSetManager` 检查到有足够内存拉取任务结果时，才会加上该任务结果的大小。

</td>
</tr>
</table>

## 内部方法 `abortIfCompletelyBlacklisted` { #abortIfCompletelyBlacklisted }

```scala
abortIfCompletelyBlacklisted(
  hostToExecutors: HashMap[String, HashSet[String]]): Unit
```

`abortIfCompletelyBlacklisted`……FIXME

!!! note

    只有在调用 `TaskSchedulerImpl` 的 [resourceOffers](TaskSchedulerImpl.md#resourceOffers) 时，才会使用 `abortIfCompletelyBlacklisted`。

## TaskSetManager 是 Schedulable { #schedulable }

`TaskSetManager` 是一个 [Schedulable](Schedulable.md)，实现如下：

* `name` 为 `TaskSet_[taskSet.stageId.toString]`
* 从不指定 `parent`，即它始终为 `null`。

    这意味着它只能是 Schedulable 树中的叶子（[Pool](Pool.md) 是其中的节点）。

* `schedulingMode` 始终返回 `SchedulingMode.NONE`（因为没有需要调度的对象）。
* `weight` 始终为 `1`。
* `minShare` 始终为 `0`。
* `runningTasks` 是内部 `runningTasksSet` 中正在运行的任务数。
* `priority` 是所拥有的 [TaskSet](TaskSet.md) 的优先级（使用 `taskSet.priority`）。
* `stageId` 是所拥有的 [TaskSet](TaskSet.md) 的阶段 ID（使用 `taskSet.stageId`）。

* `schedulableQueue` 不返回任何队列，即返回 `null`。
* `addSchedulable` 和 `removeSchedulable` 什么也不做。
* `getSchedulableByName` 始终返回 `null`。

* `getSortedTaskSetQueue` 返回只有一个元素的集合，这个元素就是它自身。

* executorLost
* [checkSpeculatableTasks](#checkSpeculatableTasks)

## 把任务标记为正在拉取间接结果：方法 `handleTaskGettingResult` { #handleTaskGettingResult }

```scala
handleTaskGettingResult(tid: Long): Unit
```

`handleTaskGettingResult` 在内部注册表 taskInfos 中找到任务 `tid` 的 [TaskInfo](TaskInfo.md)，并把它标记为正在拉取间接任务结果，然后[通知 `DAGScheduler`](DAGScheduler.md#taskGettingResult)。

!!! note

    [`TaskSchedulerImpl` 收到拉取间接任务结果的通知](TaskSchedulerImpl.md#handleTaskGettingResult)时，会执行 `handleTaskGettingResult`。

## 登记正在运行的任务：方法 `addRunningTask` { #addRunningTask }

```scala
addRunningTask(tid: Long): Unit
```

`addRunningTask` 把 `tid` 添加到内部注册表 runningTasksSet；如果定义了 `parent` 池，还会[请求该池增加正在运行的任务数](Pool.md#increaseRunningTasks)。

## 注销正在运行的任务：方法 `removeRunningTask` { #removeRunningTask }

```scala
removeRunningTask(tid: Long): Unit
```

`removeRunningTask` 从内部注册表 runningTasksSet 中移除 `tid`；如果定义了 `parent` 池，还会[请求该池减少正在运行的任务数](Pool.md#decreaseRunningTasks)。

## 检查可推测执行的任务：方法 `checkSpeculatableTasks` { #checkSpeculatableTasks }

```scala
checkSpeculatableTasks(minTimeToSpeculation: Int): Boolean
```

!!! note

    `checkSpeculatableTasks` 是 [Schedulable 契约](Schedulable.md#contract)的一部分。

`checkSpeculatableTasks` 检查 `TaskSet` 中是否有可推测执行的任务。

!!! note

    `checkSpeculatableTasks` 用于[任务推测执行](../speculative-execution-of-tasks.md)。

如果 TaskSetManager 处于僵尸状态，或 TaskSet 中只有一个任务，它就认为没有可推测执行的任务。

该方法默认假设没有可推测执行的任务，然后继续处理。

它计算推测执行所需的最少已完成任务数（所有已完成任务数乘以 [spark.speculation.quantile](../configuration-properties.md#spark.speculation.quantile)）。

日志中会出现如下 DEBUG 消息：

```
DEBUG Checking for speculative tasks: minFinished = [minFinishedForSpeculation]
```

然后检查该数字是否大于或等于成功完成的任务数（使用 `tasksSuccessful`）。

接着，它（使用内部注册表 `taskInfos`）计算所有成功完成任务的耗时中位数，并用中位数乘以 [spark.speculation.multiplier](../configuration-properties.md#spark.speculation.multiplier) 得到任务时长阈值，该阈值必须小于或等于 `100`。

日志中会出现如下 DEBUG 消息：

```
DEBUG Task length threshold for speculation: [threshold]
```

对于（内部注册表 `taskInfos` 中的）每个任务，如果它尚未被标记为成功（使用 `successful`）、只有一个副本在运行（使用 `copiesRunning`）、耗时超过计算出的阈值，且不在 `speculatableTasks` 中，就认为它 *可推测执行*。

日志中会出现如下 INFO 消息：

```
INFO Marking task [index] in stage [taskSet.id] (on [info.host]) as speculatable because it ran more than [threshold] ms
```

该任务会被加入内部集合 `speculatableTasks`，方法返回真。

## 内部方法 `getAllowedLocalityLevel` { #getAllowedLocalityLevel }

```scala
getAllowedLocalityLevel(curTime: Long): TaskLocality.TaskLocality
```

`getAllowedLocalityLevel`……FIXME

!!! note

    只有在调用 `TaskSetManager` 的 [resourceOffer](#resourceOffer)（针对给定的资源 offer 查找要执行的任务）时，才会使用 `getAllowedLocalityLevel`。

## （针对给定的资源 offer）查找要执行的任务：方法 `resourceOffer` { #resourceOffer }

```scala
resourceOffer(
  execId: String,
  host: String,
  maxLocality: TaskLocality): Option[TaskDescription]
```

（仅当定义了 TaskSetBlacklist 时）`resourceOffer` 请求 `TaskSetBlacklist` 检查输入的 [executor `execId`](TaskSetBlacklist.md#isExecutorBlacklistedForTaskSet) 或[节点 `host`](TaskSetBlacklist.md#isNodeBlacklistedForTaskSet) 是否已被列入黑名单。

如果 `TaskSetManager` 处于僵尸状态，或资源 offer（executor 和主机）已被列入黑名单，`resourceOffer` 就找不到要执行的任务（不返回 [TaskDescription](TaskDescription.md)）。

!!! note

    只有当 `TaskSetManager` 不处于僵尸状态、资源 offer 也未被列入黑名单时，`resourceOffer` 才会为该资源 offer 查找要调度的任务。

`resourceOffer` 计算选择任务时允许的任务本地性。如果输入的 `maxLocality` 不是 `NO_PREF`，`resourceOffer` 会（针对当前时间）调用 getAllowedLocalityLevel；如果结果更本地化（更具体），就把它设为当前的任务本地性。

!!! note

    [TaskLocality](TaskSchedulerImpl.md) 从最本地化的 `PROCESS_LOCAL`、`NODE_LOCAL`，经 `NO_PREF` 和 `RACK_LOCAL`，到 `ANY`。

`resourceOffer` （根据本地性信息）取出一个要执行的任务。

如果找到了任务（索引），`resourceOffer` 会（从注册表 tasks 中）取出该 [Task](Task.md)。

`resourceOffer` [从 `TaskSchedulerImpl` 获取新任务的 ID](TaskSchedulerImpl.md)。

`resourceOffer` 递增该任务当前正在运行的副本数，并得到任务尝试编号（即该任务索引在 taskAttempts 中的条目数）。

`resourceOffer` 创建一个 [TaskInfo](TaskInfo.md)，并把它登记到 taskInfos 和 taskAttempts 中。

如果可接受的最大任务本地性不是 `NO_PREF`，`resourceOffer` 会（使用该任务的本地性）调用 [getLocalityIndex](#getLocalityIndex)，把结果记为 [currentLocalityIndex](#currentLocalityIndex)，并把当前时间记为 lastLaunchTime。

`resourceOffer` 序列化该任务。

!!! note

    `resourceOffer` 使用 [`SparkEnv` 访问闭包 `Serializer`](../SparkEnv.md#closureSerializer)，并[创建它的实例](../serializer/Serializer.md#newInstance)。

如果任务序列化失败，日志中会出现如下 ERROR 消息：

```text
Failed to serialize task [taskId], not attempting to retry it.
```

`resourceOffer` 以如下消息中止该 `TaskSet`，并报告 `TaskNotSerializableException`。

```text
Failed to serialize task [taskId], not attempting to retry it. Exception during serialization: [exception]
```

`resourceOffer` 检查序列化后任务的大小。如果大于 `100` kB，日志中会出现如下 WARN 消息：

```text
Stage [id] contains a task of very large size ([size] KB). The maximum recommended task size is 100 KB.
```

!!! note

    序列化任务的大小阈值（即 `100` kB）不可配置。

如果序列化顺利且大小也合适，`resourceOffer` 会把该任务登记为正在运行。

日志中会出现如下 INFO 消息：

```text
Starting [name] (TID [id], [host], executor [id], partition [id], [taskLocality], [size] bytes)
```

例如：

```text
Starting task 1.0 in stage 0.0 (TID 1, localhost, partition 1, PROCESS_LOCAL, 2054 bytes)
```

`resourceOffer` [通知 `DAGScheduler` 该任务已启动](DAGScheduler.md#taskStarted)。

!!! important

    此时 `TaskSetManager` 会告知 `DAGScheduler` 某个任务已启动。

!!! note

    只有在调用 `TaskSchedulerImpl` 的 [resourceOfferSingleTaskSet](TaskSchedulerImpl.md#resourceOfferSingleTaskSet) 时，才会使用 `resourceOffer`。

## （根据本地性信息）取出要执行的任务：内部方法 `dequeueTask` { #dequeueTask }

```scala
dequeueTask(execId: String, host: String, maxLocality: TaskLocality): Option[(Int, TaskLocality, Boolean)]
```

`dequeueTask` 先在登记到 executor `execId` 上执行的任务（索引）中，查找满足本地性要求的最大任务索引。如果找到，`dequeueTask` 返回该索引、任务本地性 `PROCESS_LOCAL`，以及处于关闭状态的推测执行标记。

然后，`dequeueTask` 遍历所有可能的[任务本地性](TaskSchedulerImpl.md#TaskLocality)，检查在给定的 `maxLocality` 下允许哪些本地性。

`dequeueTask` 依次检查 `NODE_LOCAL`、`NO_PREF`、`RACK_LOCAL` 和 `ANY`。

对于 `NODE_LOCAL`，`dequeueTask` 在登记到主机 `host` 上执行的任务（索引）中查找满足本地性要求的最大任务索引；如果找到，返回该索引、任务本地性 `NODE_LOCAL`，以及处于关闭状态的推测执行标记。

对于 `NO_PREF`，`dequeueTask` 在内部注册表 pendingTasksWithNoPrefs 中查找满足本地性要求的最大任务索引；如果找到，返回该索引、任务本地性 `PROCESS_LOCAL`，以及处于关闭状态的推测执行标记。

!!! note

    对于 `NO_PREF`，任务本地性为 `PROCESS_LOCAL`。

对于 `RACK_LOCAL`，`dequeueTask` [查找输入 `host` 所在的机架](TaskSchedulerImpl.md)；如果有，就在登记到该机架上执行的任务（索引）中查找满足本地性要求的最大任务索引。如果找到，`dequeueTask` 返回该索引、任务本地性 `RACK_LOCAL`，以及处于关闭状态的推测执行标记。

对于 `ANY`，`dequeueTask` 在内部注册表 allPendingTasks 中查找满足本地性要求的最大任务索引；如果找到，返回该索引、任务本地性 `ANY`，以及处于关闭状态的推测执行标记。

最后，如果找不到任务，`dequeueTask` 会调用 dequeueSpeculativeTask；如果找到，返回其索引、本地性，以及处于打开状态的推测执行标记。

!!! note

    只有当 `dequeueTask` 在可用的任务本地性中都没有找到任务、但找到了推测执行任务时，才会为该任务打开推测执行标记。

!!! note

    只有在调用 `TaskSetManager` 的 [resourceOffer](#resourceOffer)（针对给定的资源 offer 查找要执行的任务）时，才会使用 `dequeueTask`。

## 查找最大任务索引（未被列入黑名单、没有副本在运行且尚未完成）：内部方法 `dequeueTaskFromList` { #dequeueTaskFromList }

```scala
dequeueTaskFromList(
  execId: String,
  host: String,
  list: ArrayBuffer[Int]): Option[Int]
```

`dequeueTaskFromList` 从后往前（从最后一个条目到第一个条目）取出输入 `list` 中的任务索引。对于每个索引，`dequeueTaskFromList` 检查它在输入的 executor `execId` 和 `host` 上是否被列入黑名单；如果没有，再检查：

* 该任务当前正在运行的副本数为 `0`

* 该任务尚未被标记为已完成

如果满足，`dequeueTaskFromList` 返回该任务索引。

如果 `dequeueTaskFromList` 检查完所有索引后，没有任何索引通过检查，`dequeueTaskFromList` 就返回 `None`（表示没有满足要求的索引）。

!!! note

    只有在调用 `TaskSetManager` 的 [dequeueTask](#dequeueTask)（根据给定的本地性信息取出要执行的任务）时，才会使用 `dequeueTaskFromList`。

## 查找登记到 executor 上执行的任务（索引）：内部方法 `getPendingTasksForExecutor` { #getPendingTasksForExecutor }

```scala
getPendingTasksForExecutor(executorId: String): ArrayBuffer[Int]
```

`getPendingTasksForExecutor` （在内部注册表 pendingTasksForExecutor 中）查找登记到输入的 executor `executorId` 上执行的待执行任务（索引）。

!!! note

    `getPendingTasksForExecutor` 可能找不到匹配的任务，此时返回空集合。

!!! note

    只有在调用 `TaskSetManager` 的 [dequeueTask](#dequeueTask)（根据给定的本地性信息取出要执行的任务）时，才会使用 `getPendingTasksForExecutor`。

## 查找登记到主机上执行的任务（索引）：内部方法 `getPendingTasksForHost` { #getPendingTasksForHost }

```scala
getPendingTasksForHost(host: String): ArrayBuffer[Int]
```

`getPendingTasksForHost` （在内部注册表 pendingTasksForHost 中）查找登记到输入的主机 `host` 上执行的待执行任务（索引）。

!!! note

    `getPendingTasksForHost` 可能找不到匹配的任务，此时返回空集合。

!!! note

    只有在调用 `TaskSetManager` 的 [dequeueTask](#dequeueTask)（根据给定的本地性信息取出要执行的任务）时，才会使用 `getPendingTasksForHost`。

## 查找登记到机架上执行的任务（索引）：内部方法 `getPendingTasksForRack` { #getPendingTasksForRack }

```scala
getPendingTasksForRack(rack: String): ArrayBuffer[Int]
```

`getPendingTasksForRack` （在内部注册表 pendingTasksForRack 中）查找登记到输入的机架 `rack` 上执行的待执行任务（索引）。

!!! note

    `getPendingTasksForRack` 可能找不到匹配的任务，此时返回空集合。

!!! note

    只有在调用 `TaskSetManager` 的 [dequeueTask](#dequeueTask)（根据给定的本地性信息取出要执行的任务）时，才会使用 `getPendingTasksForRack`。

## 调度 TaskSet 中的任务 { #scheduling-tasks }

!!! caution

    FIXME

每提交一个 TaskSet，都会创建一个新的 `TaskSetManager`。提交执行的 TaskSet 完全由该 TaskSetManager 独占。

!!! caution

    FIXME 一张 `TaskSetManager` 拥有 TaskSet 的示意图

!!! caution

    FIXME 哪个组件同时知道 TaskSet 和 TaskSetManager？TaskSet 不是由 DAGScheduler *创建*、而 TaskSetManager 只由 TaskSchedulerImpl 使用吗？

TaskSetManager 按 executor、主机、机架或无本地性偏好，分别记录待执行的任务。

## 本地性感知调度（又称延迟调度） { #locality-aware-scheduling }

TaskSetManager 为 TaskSet 计算用于延迟调度的本地性级别。计算过程中，日志中会出现如下 DEBUG 消息：

```
DEBUG Valid locality levels for [taskSet]:  [levels]
```

!!! caution

    FIXME 什么是延迟调度？

## 事件 { #events }

任务结束后，`TaskSetManager` 会通知 [DAGScheduler](DAGScheduler.md#taskEnded)。

!!! caution

    FIXME

## 记录成功的任务并通知 DAGScheduler：方法 `handleSuccessfulTask` { #handleSuccessfulTask }

```scala
handleSuccessfulTask(
  tid: Long,
  result: DirectTaskResult[_]): Unit
```

`handleSuccessfulTask` 把任务 `tid` 记录为已完成，[通知 `DAGScheduler` 该任务已结束](DAGScheduler.md#taskEnded)，并尝试把 `TaskSet` 标记为已完成。

!!! note

    [`TaskSchedulerImpl` 获知任务 `tid` 已成功完成（且任务结果已反序列化）](TaskSchedulerImpl.md#handleSuccessfulTask)之后，会执行 `handleSuccessfulTask`。

在内部，`handleSuccessfulTask` （在内部注册表 taskInfos 中）找到 [TaskInfo](TaskInfo.md)，并把它标记为 `FINISHED`。

然后，它从内部注册表 runningTasksSet 中移除任务 `tid`。

`handleSuccessfulTask` [通知 `DAGScheduler` 任务 `tid` 已成功结束](DAGScheduler.md#taskEnded)（传入内部注册表 tasks 中的 `Task` 对象，结果为 `Success`）。

此时，`handleSuccessfulTask` 找到任务 `tid` 的其他正在运行的任务尝试，并[请求 `SchedulerBackend` 杀死它们](SchedulerBackend.md#killTask)（既然至少有一次任务尝试已成功完成，它们就不再需要了）。日志中会出现如下 INFO 消息：

```text
Killing attempt [attemptNumber] for task [id] in stage [id] (TID [id]) on [host] as the attempt [attemptNumber] succeeded on [host]
```

!!! caution

    FIXME 审校 `taskAttempts`

如果 `tid` _尚未_ 被记录为成功，`handleSuccessfulTask` 会递增计数器 tasksSuccessful。日志中会出现如下 INFO 消息：

```text
Finished task [id] in stage [id] (TID [taskId]) in [duration] ms on [host] (executor [executorId]) ([tasksSuccessful]/[numTasks])
```

任务 `tid` 被标记为成功。如果成功完成的任务数恰好等于（`TaskSet` 中）要执行的任务数，`TaskSetManager` 就进入僵尸状态。

如果任务 `tid` 已经被记录为成功，日志中 _只会_ 出现如下 INFO 消息：

```text
Ignoring task-finished event for [id] in stage [id] because task [index] has already completed successfully
```

最后，`handleSuccessfulTask` 尝试把 `TaskSet` 标记为已完成。

!!! note

    只有在调用 `TaskSchedulerImpl` 的 [handleSuccessfulTask](TaskSchedulerImpl.md#handleSuccessfulTask) 时，才会使用 `handleSuccessfulTask`。

## 尝试把 TaskSet 标记为已完成：内部方法 `maybeFinishTaskSet` { #maybeFinishTaskSet }

```scala
maybeFinishTaskSet(): Unit
```

当没有其他正在运行的任务、且 TaskSetManager 不处于僵尸状态时，`maybeFinishTaskSet` 会[通知 `TaskSchedulerImpl` 某个 `TaskSet` 已完成](TaskSchedulerImpl.md#taskSetFinished)。

## 失败时重试任务 { #task-retries }

!!! caution

    FIXME

最多尝试 [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures) 次

## 任务重试与 `spark.task.maxFailures`

启动 Spark 程序时，可以设置 [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures)，即 `TaskSetManager` 放弃并把作业标记为失败之前可接受的失败次数。

!!! tip

    在使用 local master 的 Spark shell 中，[spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures) 固定为 `1`，需要使用 [local-with-retries master](../local/index.md) 才能把它改成其他值。

下面的示例会执行一个有两个分区的作业，并让其中一个分区始终失败（抛出异常）。目的是了解 TaskSet 中某个阶段的任务执行重试行为。这里只看一次任务执行，即 `0.0`。

```
$ ./bin/spark-shell --master "local[*, 5]"
...
scala> sc.textFile("README.md", 2).mapPartitionsWithIndex((idx, it) => if (idx == 0) throw new Exception("Partition 2 marked failed") else it).count
...
15/10/27 17:24:56 INFO DAGScheduler: Submitting 2 missing tasks from ResultStage 1 (MapPartitionsRDD[7] at mapPartitionsWithIndex at <console>:25)
15/10/27 17:24:56 DEBUG DAGScheduler: New pending partitions: Set(0, 1)
15/10/27 17:24:56 INFO TaskSchedulerImpl: Adding task set 1.0 with 2 tasks
...
15/10/27 17:24:56 INFO TaskSetManager: Starting task 0.0 in stage 1.0 (TID 2, localhost, partition 0,PROCESS_LOCAL, 2062 bytes)
...
15/10/27 17:24:56 INFO Executor: Running task 0.0 in stage 1.0 (TID 2)
...
15/10/27 17:24:56 ERROR Executor: Exception in task 0.0 in stage 1.0 (TID 2)
java.lang.Exception: Partition 2 marked failed
...
15/10/27 17:24:56 INFO TaskSetManager: Starting task 0.1 in stage 1.0 (TID 4, localhost, partition 0,PROCESS_LOCAL, 2062 bytes)
15/10/27 17:24:56 INFO Executor: Running task 0.1 in stage 1.0 (TID 4)
15/10/27 17:24:56 INFO HadoopRDD: Input split: file:/Users/jacek/dev/oss/spark/README.md:0+1784
15/10/27 17:24:56 ERROR Executor: Exception in task 0.1 in stage 1.0 (TID 4)
java.lang.Exception: Partition 2 marked failed
...
15/10/27 17:24:56 ERROR Executor: Exception in task 0.4 in stage 1.0 (TID 7)
java.lang.Exception: Partition 2 marked failed
...
15/10/27 17:24:56 INFO TaskSetManager: Lost task 0.4 in stage 1.0 (TID 7) on executor localhost: java.lang.Exception (Partition 2 marked failed) [duplicate 4]
15/10/27 17:24:56 ERROR TaskSetManager: Task 0 in stage 1.0 failed 5 times; aborting job
15/10/27 17:24:56 INFO TaskSchedulerImpl: Removed TaskSet 1.0, whose tasks have all completed, from pool
15/10/27 17:24:56 INFO TaskSchedulerImpl: Cancelling stage 1
15/10/27 17:24:56 INFO DAGScheduler: ResultStage 1 (count at <console>:25) failed in 0.058 s
15/10/27 17:24:56 DEBUG DAGScheduler: After removal of stage 1, remaining stages = 0
15/10/27 17:24:56 INFO DAGScheduler: Job 1 failed: count at <console>:25, took 0.085810 s
org.apache.spark.SparkException: Job aborted due to stage failure: Task 0 in stage 1.0 failed 5 times, most recent failure: Lost task 0.4 in stage 1.0 (TID 7, localhost): java.lang.Exception: Partition 2 marked failed
```

## 中止 TaskSet：方法 `abort` { #abort }

```scala
abort(
  message: String,
  exception: Option[Throwable] = None): Unit
```

`abort` 通知 [`DAGScheduler` 该 `TaskSet` 已被中止](DAGScheduler.md#taskSetFailed)。

!!! caution

    FIXME 配一张调用 DAGScheduler 的图

TaskSetManager 进入僵尸状态。

最后，`abort` 尝试把 `TaskSet` 标记为已完成。

以下情况会使用 `abort`：

* 调用 `TaskResultGetter` 的 [enqueueSuccessfulTask](TaskResultGetter.md#enqueueSuccessfulTask) 时（且该调用失败）

* 调用 `TaskSchedulerImpl` 的 [cancelTasks](TaskSchedulerImpl.md#cancelTasks) 和 [error](TaskSchedulerImpl.md) 时

* 调用 `TaskSetManager` 的 [resourceOffer](#resourceOffer)、abortIfCompletelyBlacklisted、canFetchMoreResults 和 handleFailedTask 时

* 请求 `DriverEndpoint` [在 executor 上启动任务](DriverEndpoint.md#launchTasks)时

## 收到任务失败的通知：方法 `handleFailedTask` { #handleFailedTask }

```scala
handleFailedTask(
  tid: Long,
  state: TaskState,
  reason: TaskFailedReason): Unit
```

`handleFailedTask` 在内部注册表 taskInfos 中找到任务 `tid` 的 [TaskInfo](TaskInfo.md)；如果该任务已被标记为失败或已被杀死，就直接退出。

**TaskSetManager 收到任务失败的通知**

![](../images/TaskSetManager-handleFailedTask.png)

!!! note

    [`TaskSchedulerImpl` 获知任务 `tid` 失败](TaskSchedulerImpl.md#handleFailedTask)或 executor 丢失之后，会执行 `handleFailedTask`。无论哪种情况，任务都没能成功完成，或没能汇报自己的状态。

`handleFailedTask` 从正在运行任务的内部注册表中注销任务 `tid`，然后[把对应的 `TaskInfo` 标记为已结束](TaskInfo.md#markFinished)（传入输入的 `state`）。

`handleFailedTask` 将内部注册表 copiesRunning 中任务 `tid` 正在运行的副本数减一。

!!! note

    启用[任务推测执行](../speculative-execution-of-tasks.md)后，同一个任务可能有多个副本同时运行。

`handleFailedTask` 使用以下模式作为失败原因：

```
Lost task [id] in stage [taskSetId] (TID [tid], [host], executor [executorId]): [reason]
```

然后，`handleFailedTask` 根据输入的 `reason` 计算失败异常（详情请点击链接）：

* FetchFailed
* ExceptionFailure
* ExecutorLostFailure
* 其他 TaskFailedReason

!!! note

    关于如何“计算”最终失败异常的说明已移到下面相应的小节，以便阅读起来更顺畅、更易理解。

`handleFailedTask` [通知 `DAGScheduler` 任务 `tid` 已结束](DAGScheduler.md#taskEnded)（传入内部注册表 tasks 中的 `Task` 实例、输入的 `reason`、`null` 结果、按失败情况计算出的 `accumUpdates`，以及 [TaskInfo](TaskInfo.md)）。

!!! important

    此时 `TaskSetManager` 会告知 `DAGScheduler` 某个任务已结束。

如果任务 `tid` 已经（在内部注册表 successful 中）被标记为已完成，日志中会出现如下 INFO 消息：

```text
Task [id] in stage [id] (TID [tid]) failed, but the task will not be re-executed (either because the task failed with a shuffle data fetch failure, so the previous stage needs to be re-run, or because a different copy of the task has already succeeded).
```

!!! tip

    阅读[任务推测执行](../speculative-execution-of-tasks.md)，了解为什么同一个任务可能被执行多次。

但如果任务 `tid` 未被记录为已完成，`handleFailedTask` 会把它记录为待执行。

如果 `TaskSetManager` 不处于僵尸状态，并且根据失败原因 `reason`，本次失败应计入中止阶段前允许的最大任务失败次数（即启用了属性 `TaskFailedReason.countTowardsTaskFailures`），就会[通知可选的 `TaskSetBlacklist`](TaskSetBlacklist.md#updateBlacklistForFailedTask)（传入主机、executor 和任务索引）。然后，`handleFailedTask` 递增任务 `tid` 的失败次数，并检查失败次数是否大于或等于[每个 `TaskSet` 允许的任务失败次数](#maxTaskFailures)（在[创建 `TaskSetManager`](#creating-instance) 时定义）。

如果是，即任务 `tid` 的失败次数达到最大值，日志中会出现如下 ERROR 消息：

```
ERROR Task [id] in stage [id] failed [maxTaskFailures] times; aborting job
```

然后，`handleFailedTask` 以如下消息中止该 `TaskSet` 并退出：

```
Task [index] in stage [id] failed [maxTaskFailures] times, most recent failure: [failureReason]
```

最后（任务 `tid` 的失败次数超过可接受次数的情况除外），`handleFailedTask` 尝试把 `TaskSet` 标记为已完成。

!!! note

    以下情况会使用 `handleFailedTask`：

    * 请求 `TaskSchedulerImpl` [处理失败的任务](TaskSchedulerImpl.md#handleFailedTask)时

    * 请求 `TaskSetManager` 处理成功的任务和处理丢失的 executor 时

### TaskFailedReason `FetchFailed` { #handleFailedTask-FetchFailed }

对于 `FetchFailed`，日志中会出现如下 WARN 消息：

```
WARN Lost task [id] in stage [id] (TID [tid], [host], executor [id]): [reason]
```

如果内部注册表 successful 尚未将 `tid` 标记为成功，就将其标记为成功，并增加 `TaskSet` 中成功任务的数量。

`TaskSetManager` 进入僵尸状态。

失败异常为空。

### TaskFailedReason `ExceptionFailure` { #handleFailedTask-ExceptionFailure }

对于 `ExceptionFailure`，`handleFailedTask` 检查异常是否为 `NotSerializableException` 类型。如果是，日志中会出现如下 ERROR 消息：

```
ERROR Task [id] in stage [id] (TID [tid]) had a not serializable result: [description]; not retrying
```

然后，`handleFailedTask` 中止该 `TaskSet` 并退出。

否则，如果异常不是 `NotSerializableException` 类型，`handleFailedTask` 会访问累加器，并判断应打印（带有失败原因的）WARN 消息还是 INFO 消息。

如果该失败已经报告过（因此是重复的），会先检查 [spark.logging.exceptionPrintInterval](../configuration-properties.md)，再决定是否完整重新打印重复的异常。

完整打印 `ExceptionFailure` 时，日志中会出现如下 WARN 消息：

```
WARN Lost task [id] in stage [id] (TID [tid], [host], executor [id]): [reason]
```

否则，日志中会出现如下 INFO 消息：

```
INFO Lost task [id] in stage [id] (TID [tid]) on [host], executor [id]: [className] ([description]) [duplicate [dupCount]]
```

`ExceptionFailure` 中的异常成为失败异常。

### TaskFailedReason `ExecutorLostFailure` { #handleFailedTask-ExecutorLostFailure }

对于 `ExecutorLostFailure`，如果 `exitCausedByApp` 为假，日志中会出现如下 INFO 消息：

```
INFO Task [tid] failed because while it was being computed, its executor exited for a reason unrelated to the task. Not counting this failure towards the maximum number of failures for the task.
```

失败异常为空。

### 其他 TaskFailedReason { #handleFailedTask-TaskFailedReason }

对于其他 TaskFailedReason，日志中会出现如下 WARN 消息：

```
WARN Lost task [id] in stage [id] (TID [tid], [host], executor [id]): [reason]
```

失败异常为空。

## （按首选位置）把任务登记为待执行：内部方法 `addPendingTask` { #addPendingTask }

```scala
addPendingTask(index: Int): Unit
```

`addPendingTask` 根据任务的首选位置，把任务 `index` 登记到相应的待执行任务列表中，以供后续调度。

在内部，`addPendingTask` 根据给定的 `index` 获取[任务的首选位置](Task.md#preferredLocations)，并针对每个首选位置，把该任务登记到相应的内部待执行任务注册表中：

* [TaskLocation](TaskLocation.md) 为 `ExecutorCacheTaskLocation` 时，登记到 pendingTasksForExecutor。
* 针对 [TaskLocation](TaskLocation.md) 的主机，登记到 pendingTasksForHost。
* 针对（[TaskLocation](TaskLocation.md) 的）主机，[从 `TaskSchedulerImpl` 获取所在机架](TaskSchedulerImpl.md)，登记到 pendingTasksForRack。

如果 [TaskLocation](TaskLocation.md) 是 `HDFSCacheTaskLocation`，`addPendingTask` 会[从 `TaskSchedulerImpl` 获取首选位置所在主机上的 executor](TaskSchedulerImpl.md)，并把该任务登记到 pendingTasksForExecutor 中每个 executor 名下（如果有）。

日志中会出现如下 INFO 消息：

```
INFO Pending task [index] has a cached location at [host] , where there are executors [executors]
```

如果 `addPendingTask` 无法为首选位置 `HDFSCacheTaskLocation` 找到 executor，日志中会出现如下 DEBUG 消息：

```
DEBUG Pending task [index] has a cached location at [host] , but there are no executors alive there.
```

如果该任务没有位置偏好，`addPendingTask` 会把它登记到 pendingTasksWithNoPrefs。

`addPendingTask` 总是会把该任务登记到 allPendingTasks。

!!! note

    [创建 `TaskSetManager`](#creating-instance) 时会立即使用 `addPendingTask`，之后在处理任务失败或 executor 丢失时也会使用。

## 重新入队 ShuffleMapTask（未使用 ExternalShuffleService 时）并把丢失 executor 上所有正在运行的任务报告为失败：方法 `executorLost` { #executorLost }

```scala
executorLost(execId: String, host: String, reason: ExecutorLossReason): Unit
```

`executorLost` 在未使用[外部 shuffle 服务](../external-shuffle-service/index.md)时，会把丢失的 executor 上已完成的所有 [ShuffleMapTask](ShuffleMapTask.md) 重新入队。无论是否使用该服务，都会把该 executor 上正在运行的所有任务报告为失败。

!!! note

    `executorLost` 是 [Schedulable 契约](Schedulable.md#contract)的一部分，[`TaskSchedulerImpl` 用它把 executor 丢失的消息通知给各个 `TaskSetManagers`](TaskSchedulerImpl.md#removeExecutor)。

!!! note

    由于 `TaskSetManager` 管理单个 [TaskSet](TaskSet.md) 中任务的执行，当某个 executor 丢失时，曾在该失败 executor 上运行的受影响任务需要重新入队。`executorLost` 就是向所有 `TaskSetManagers`“宣告”这一事件的机制。

在内部，`executorLost` 首先检查这些任务是否为 [ShuffleMapTask](ShuffleMapTask.md)，以及是否启用了[外部 shuffle 服务](../external-shuffle-service/index.md)（发生故障时，它可以提供 map shuffle 输出）。

!!! note

    `executorLost` 只检查 tasks 中的第一个任务，因为它假设其他任务属于同一个阶段。如果该任务是 [ShuffleMapTask](ShuffleMapTask.md)，整个 [TaskSet](#taskSet) 就是针对某个 [ShuffleMapStage](ShuffleMapStage.md) 的。

!!! note

    `executorLost` 使用 [`SparkEnv` 访问当前的 `BlockManager`](../SparkEnv.md#blockManager)，并（根据配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled)）确定是否[启用了外部 shuffle 服务](../storage/BlockManager.md#externalShuffleServiceEnabled)。

如果 `executorLost` 确实是因为执行过（该 `TaskSetManager` 所管理的）[ShuffleMapStage](ShuffleMapStage.md) 任务的 executor 丢失，并且没有启用外部 shuffle 服务，`executorLost` 会找出调度到这个丢失 executor 上的所有任务，并把其中已成功完成的任务标记为尚未执行。

!!! note

    对于丢失 executor 上的每个任务，`executorLost` 都会在 successful 中把它记录为 `false`，并递减 [copiesRunning copiesRunning](#copiesRunning copiesRunning) 和 tasksSuccessful。

`executorLost` （按首选位置）把每个任务登记为待执行，并[通知 `DAGScheduler`（丢失 executor 上的）这些任务已结束](DAGScheduler.md#taskEnded)（原因为 [Resubmitted](DAGScheduler.md#handleTaskCompletion-Resubmitted)）。

!!! note

    `executorLost` 使用 [`TaskSchedulerImpl` 访问 `DAGScheduler`](TaskSchedulerImpl.md)。`TaskSchedulerImpl` 是在[创建 `TaskSetManager`](#creating-instance) 时给定的。

无论该 `TaskSetManager` 是否管理 `ShuffleMapTasks`（它也可能管理 [ResultTask](ResultTask.md)），也无论是否使用外部 shuffle 服务，`executorLost` 都会找出这个丢失 executor 上当前正在运行的所有任务，并把它们报告为失败（任务状态为 `FAILED`）。

!!! note

    `executorLost` 会判断 executor 丢失是否由应用程序故障引起：以 `ExecutorExited` 的退出状态为判断依据；`ExecutorKilled` 不算应用程序故障；其他任何原因都算应用程序故障。

`executorLost` [重新计算本地性偏好](#recomputeLocality)。

## <span id="canFetchMoreResults"> 检查是否有足够内存容纳更多任务结果

```scala
canFetchMoreResults(
  size: Long): Boolean
```

`canFetchMoreResults` 检查是否有足够内存拉取某个任务的结果。

在内部，`canFetchMoreResults` 把内部的 totalResultSize 加上输入的 `size`（即某个任务结果的大小），并递增内部的 calculatedTasks。

如果当前内部的 totalResultSize 大于[最大结果大小](../configuration-properties.md)，`canFetchMoreResults` 会在日志中打印如下 ERROR 消息：

```text
Total size of serialized results of [calculatedTasks] tasks ([totalResultSize]) is bigger than spark.driver.maxResultSize ([maxResultSize])
```

最后，`canFetchMoreResults` 中止该 [TaskSet](#taskSet) 并返回 `false`。

否则，`canFetchMoreResults` 返回 `true`。

请求 `TaskResultGetter` [把成功的任务入队](TaskResultGetter.md#enqueueSuccessfulTask)时，会使用 `canFetchMoreResults`。
-->

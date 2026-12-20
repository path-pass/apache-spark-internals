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

创建过程中，`TaskSetManager` [从 `MapOutputTracker` 获取当前 epoch](MapOutputTracker.md#getEpoch)，并把它设置到任务集中的所有任务上。

!!! note
    `TaskSetManager` 通过 [TaskSchedulerImpl](#sched) [访问当前的 `MapOutputTracker`](TaskSchedulerImpl.md#mapOutputTracker)。

`TaskSetManager` 会记录如下 DEBUG 日志：

```text
Epoch for [taskSet]: [epoch]
```

`TaskSetManager` 按分区编号从大到小的顺序，[把任务添加为待执行任务](#addPendingTask)。

### 任务失败次数 { #maxTaskFailures }

传给 `TaskSetManager` 的 `maxTaskFailures` 表示[单个任务的失败](#handleFailedTask)次数上限。达到该上限时，就会[中止](#abort)整个 [TaskSet](#taskSet)。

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
* 调用 `TaskSetManager` 的 [resourceOffer](#resourceOffer)、[checkSpeculatableTasks](#checkSpeculatableTasks) 和 [getLocalityWait](#getLocalityWait) 时

## resourceOffer { #resourceOffer }

```scala
resourceOffer(
  execId: String,
  host: String,
  maxLocality: TaskLocality.TaskLocality,
  taskCpus: Int = sched.CPUS_PER_TASK,
  taskResourceAssignments: Map[String, ResourceInformation] = Map.empty): (Option[TaskDescription], Boolean, Int)
```

如果给定的 `TaskLocality` 不是 `NO_PREF`，`resourceOffer` 会[确定允许的本地性级别](#getAllowedLocalityLevel)。

`resourceOffer` 针对给定的 `execId`、`host` 和允许的本地性级别执行 [dequeueTask](#dequeueTask)，结果可能得到一个 [TaskDescription](TaskDescription.md)，也可能得不到。

最后，`resourceOffer` 返回 `TaskDescription`、`hasScheduleDelayReject`，以及取出的任务的索引（如果有）。

---

如果该 `TaskSetManager` 的 [isZombie](#isZombie) 为真，或者应忽略（即 _排除_）来自给定 `host` 或 `execId` 的 offer，`resourceOffer` 就返回元组 `(None, false, -1)`。

---

以下情况会使用 `resourceOffer`：

* 调用 `TaskSchedulerImpl` 的 [resourceOfferSingleTaskSet](TaskSchedulerImpl.md#resourceOfferSingleTaskSet) 时

## 本地性等待 { #getLocalityWait }

```scala
getLocalityWait(
  level: TaskLocality.TaskLocality): Long
```

如果 [legacyLocalityWaitReset](#legacyLocalityWaitReset) 和 [isBarrier](#isBarrier) 标志都已启用，`getLocalityWait` 为 `0`。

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

* [创建](#localityWaits) `TaskSetManager` 以及它[重新计算本地性偏好](#recomputeLocality)时

## spark.driver.maxResultSize { #maxResultSize }

`TaskSetManager` 使用配置属性 [spark.driver.maxResultSize](../configuration-properties.md#spark.driver.maxResultSize) [检查是否有足够内存容纳更多任务结果](#canFetchMoreResults)。

## 重新计算任务本地性偏好 { #recomputeLocality }

```java
recomputeLocality(): Unit
```

如果处于[僵尸](#isZombie)状态，`recomputeLocality` 什么也不做。

`recomputeLocality` 重新计算内部字段 [myLocalityLevels](#myLocalityLevels)、[localityWaits](#localityWaits) 和 [currentLocalityIndex](#currentLocalityIndex)。

`recomputeLocality` [为已调度的任务计算本地性级别](#computeValidLocalityLevels)，并把结果保存到内部字段 [myLocalityLevels](#myLocalityLevels) 中。

`recomputeLocality` 为 [myLocalityLevels](#myLocalityLevels) 中的每个本地性级别[确定本地性等待时长](#getLocalityWait)，以此计算 [localityWaits](#localityWaits)。

`recomputeLocality` 以之前的本地性级别调用 [getLocalityIndex](#getLocalityIndex)，以此计算 [currentLocalityIndex](#currentLocalityIndex)。如果当前本地性索引大于之前的值，`recomputeLocality` 会重新计算 [currentLocalityIndex](#currentLocalityIndex)。

---

以下情况会使用 `recomputeLocality`：

* `TaskSetManager` 收到 executor 状态变化的通知时，即 executor [丢失](#executorLost)、[下线](#executorDecommission)或[新增](#executorAdded)

## 僵尸状态 { #zombie }

当任务集中的所有任务都已成功完成（无论任务尝试了多少次），或者任务集已被[中止](#abort)时，`TaskSetManager` 就处于 **僵尸** 状态。

处于僵尸状态时，`TaskSetManager` 不能启动新任务，在响应 [resourceOffers](#resourceOffer) 时也不会返回任何 `TaskDescription`。

`TaskSetManager` 会一直处于僵尸状态，直到所有任务都运行结束，以便继续跟踪和统计正在运行的任务。

## 为已调度的任务计算本地性级别 { #computeValidLocalityLevels }

```scala
computeValidLocalityLevels(): Array[TaskLocality.TaskLocality]
```

`computeValidLocalityLevels` 为已按本地性级别注册到相应注册表中的任务计算有效的本地性级别。

!!! note
    [TaskLocality](TaskSchedulerImpl.md) 是任务的本地性偏好，其取值按本地性从高到低依次为 `PROCESS_LOCAL`、`NODE_LOCAL`、`NO_PREF`、`RACK_LOCAL` 和 `ANY`。

对于注册表 [pendingTasks](#pendingTasks) 中的每个待执行任务，`computeValidLocalityLevels` 向 [TaskSchedulerImpl](#sched) 查询可接受的 `TaskLocality`：

* 对于每个 executor，`computeValidLocalityLevels` 调用 [TaskSchedulerImpl](#sched) 的 [isExecutorAlive](TaskSchedulerImpl.md#isExecutorAlive)，并添加 `PROCESS_LOCAL`
* 对于每个主机，`computeValidLocalityLevels` 调用 [TaskSchedulerImpl](#sched) 的 [hasExecutorsAliveOnHost](TaskSchedulerImpl.md#hasExecutorsAliveOnHost)，并添加 `NODE_LOCAL`
* 对于没有本地性偏好的待执行任务，`computeValidLocalityLevels` 添加 `NO_PREF`
* 对于每个机架，`computeValidLocalityLevels` 调用 [TaskSchedulerImpl](#sched) 的 [hasHostAliveOnRack](TaskSchedulerImpl.md#hasHostAliveOnRack)，并添加 `RACK_LOCAL`

`computeValidLocalityLevels` 总会注册 `ANY` 任务本地性级别。

最后，`computeValidLocalityLevels` 会记录如下 DEBUG 日志：

```text
Valid locality levels for [taskSet]: [comma-separated levels]
```

---

以下情况会使用 `computeValidLocalityLevels`：

* [创建](#myLocalityLevels) `TaskSetManager` 以及调用它的 [recomputeLocality](#recomputeLocality) 时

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
* 调用 `TaskSetManager` 的 [resourceOffers](#resourceOffers) 时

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
## Review Me

`TaskSetManager` is [created](#creating-instance) exclusively when `TaskSchedulerImpl` is requested to [create one](TaskSchedulerImpl.md#createTaskSetManager) (when submitting tasks for a given `TaskSet`).

When [created](#creating-instance) with a given [TaskSet](#taskSet), `TaskSetManager` registers all the tasks as pending execution.

`TaskSetManager` is notified when a task (from the `TaskSet` it manages) finishes -- sucessfully or due to a failure (in task execution or an executor being lost).

`TaskSetManager` uses [maxTaskFailures](#maxTaskFailures) to control how many times a single task can fail before an entire `TaskSet` gets aborted that can take the following values:

* `1` for [`local` run mode](../local/index.md)
* `maxFailures` in [Spark local-with-retries](../local/index.md#local-with-retries) (i.e. `local[N, maxFailures]`)
* [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures) configuration property for [Spark local-cluster](../local/index.md) and Spark clustered (using Spark Standalone, Mesos and YARN)

The responsibilities of a `TaskSetManager` include:

* Scheduling the tasks in a taskset
* Retrying tasks on failure
* Locality-aware scheduling via delay scheduling

<span id="internal-registries"></span>

**TaskSetManager's Internal Properties (e.g. Registries, Counters and Flags)**

<table markdown="1">
<tr markdown="1">
<th markdown="span">Name</th>
<th markdown="span">Description</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="allPendingTasks"></span> `allPendingTasks`

</td>
<td markdown="block">

Indices of all the pending tasks to execute (regardless of their localization preferences).

Updated with an task index when `TaskSetManager` registers a task as pending execution (per preferred locations).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="calculatedTasks"></span> `calculatedTasks`

</td>
<td markdown="block">

The number of the tasks that have already completed execution.

Starts from `0` when a [`TaskSetManager` is created](#creating-instance) and is only incremented when the `TaskSetManager` checks that there is enough memory to fetch a task result.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="copiesRunning"></span> `copiesRunning`

</td>
<td markdown="block">

The number of task copies currently running per task (index in its task set).

The number of task copies of a task is increased when [finds a task for execution (given resource offer)](#resourceOffer) or checking for speculatable tasks and decreased when a task fails or an executor is lost (for a shuffle map stage and no external shuffle service).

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

Current [map output tracker epoch](MapOutputTracker.md).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="failedExecutors"></span> `failedExecutors`

</td>
<td markdown="block">

Lookup table of [TaskInfo](TaskInfo.md) indices that failed to executor ids and the time of the failure.

Used in handleFailedTask.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="myLocalityLevels"></span> `myLocalityLevels`

</td>
<td markdown="block">

[`TaskLocality` locality preferences](TaskSchedulerImpl.md#TaskLocality) of the pending tasks in the [TaskSet](#taskSet) ranging from `PROCESS_LOCAL` through `NODE_LOCAL`, `NO_PREF`, and `RACK_LOCAL` to `ANY`.

!!! note

    `myLocalityLevels` may contain only a few of all the available `TaskLocality` preferences with `ANY` as a mandatory task locality preference.

[Set](#computeValidLocalityLevels) immediately when [`TaskSetManager` is created](#creating-instance).

[Recomputed](#recomputeLocality) every change in the status of executors.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="numFailures"></span> `numFailures`

</td>
<td markdown="block">

Array of the number of task failures per task.

Incremented when `TaskSetManager` handles a task failure and immediatelly checked if above [acceptable number of task failures](#maxTaskFailures).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="numTasks"></span> `numTasks`

</td>
<td markdown="block">

Number of tasks to compute.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="pendingTasksForExecutor"></span> `pendingTasksForExecutor`

</td>
<td markdown="block">

Lookup table of the indices of tasks pending execution per executor.

Updated with an task index and executor when `TaskSetManager` registers a task as pending execution (per preferred locations) (and the location is a `ExecutorCacheTaskLocation` or `HDFSCacheTaskLocation`).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="pendingTasksForHost"></span> `pendingTasksForHost`

</td>
<td markdown="block">

Lookup table of the indices of tasks pending execution per host.

Updated with an task index and host when `TaskSetManager` registers a task as pending execution (per preferred locations).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="pendingTasksForRack"></span> `pendingTasksForRack`

</td>
<td markdown="block">

Lookup table of the indices of tasks pending execution per rack.

Updated with an task index and rack when `TaskSetManager` registers a task as pending execution (per preferred locations).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="pendingTasksWithNoPrefs"></span> `pendingTasksWithNoPrefs`

</td>
<td markdown="block">

Lookup table of the indices of tasks pending execution with no location preferences.

Updated with an task index when `TaskSetManager` registers a task as pending execution (per preferred locations).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="runningTasksSet"></span> `runningTasksSet`

</td>
<td markdown="block">

Collection of running tasks that a `TaskSetManager` manages.

Used to implement runningTasks (that is simply the size of `runningTasksSet` but a required part of any [Schedulable](Schedulable.md#contract)). `runningTasksSet` is expanded when registering a running task and shrinked when unregistering a running task.

Used in [`TaskSchedulerImpl` to cancel tasks](TaskSchedulerImpl.md#cancelTasks).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="stageId"></span> `stageId`

</td>
<td markdown="block">

The stage's id a `TaskSetManager` runs for.

Set when [`TaskSetManager` is created](#creating-instance).

!!! note

    `stageId` is part of [Schedulable contract](Schedulable.md#contract).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="successful"></span> `successful`

</td>
<td markdown="block">

Status of tasks (with a boolean flag, i.e. `true` or `false`, per task).

All tasks start with their flags disabled, i.e. `false`, when [`TaskSetManager` is created](#creating-instance).

The flag for a task is turned on, i.e. `true`, when a task finishes successfully but also with a failure.

A flag is explicitly turned off only for `ShuffleMapTask` tasks when their executor is lost.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="taskAttempts"></span> `taskAttempts`

</td>
<td markdown="block">

Registry of [TaskInfo](TaskInfo.md)s per every task attempt per task.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="taskInfos"></span> `taskInfos`

</td>
<td markdown="block">

Registry of [TaskInfo](TaskInfo.md)s per task id.

Updated with the task (id) and the corresponding `TaskInfo` when `TaskSetManager` [finds a task for execution (given resource offer)](#resourceOffer).

!!! note

    It _appears_ that the entires stay forever, i.e. are never removed (perhaps because the maintenance overhead is not needed given a `TaskSetManager` is a short-lived entity).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="tasks"></span> `tasks`

</td>
<td markdown="block">

Lookup table of [Tasks](Task.md) (per partition id) to schedule execution of.

!!! note

    The tasks all belong to a single [TaskSet](#taskSet) that was given when [`TaskSetManager` was created](#creating-instance) (which actually represent a single [Stage](Stage.md)).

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

The current total size of the result of all the tasks that have finished.

Starts from `0` when [`TaskSetManager` is created](#creating-instance).

Only increased with the size of a task result whenever a `TaskSetManager` checks that there is enough memory to fetch the task result.

</td>
</tr>
</table>

## `abortIfCompletelyBlacklisted` Internal Method { #abortIfCompletelyBlacklisted }

```scala
abortIfCompletelyBlacklisted(
  hostToExecutors: HashMap[String, HashSet[String]]): Unit
```

`abortIfCompletelyBlacklisted`...FIXME

!!! note

    `abortIfCompletelyBlacklisted` is used exclusively when `TaskSchedulerImpl` is requested to [resourceOffers](TaskSchedulerImpl.md#resourceOffers).

## TaskSetManager is Schedulable { #schedulable }

`TaskSetManager` is a [Schedulable](Schedulable.md) with the following implementation:

* `name` is `TaskSet_[taskSet.stageId.toString]`
* no `parent` is ever assigned, i.e. it is always `null`.

    It means that it can only be a leaf in the tree of Schedulables (with [Pools](Pool.md) being the nodes).

* `schedulingMode` always returns `SchedulingMode.NONE` (since there is nothing to schedule).
* `weight` is always `1`.
* `minShare` is always `0`.
* `runningTasks` is the number of running tasks in the internal  `runningTasksSet`.
* `priority` is the priority of the owned [TaskSet](TaskSet.md) (using `taskSet.priority`).
* `stageId` is the stage id of the owned [TaskSet](TaskSet.md) (using `taskSet.stageId`).

* `schedulableQueue` returns no queue, i.e. `null`.
* `addSchedulable` and `removeSchedulable` do nothing.
* `getSchedulableByName` always returns `null`.

* `getSortedTaskSetQueue` returns a one-element collection with the sole element being itself.

* executorLost
* [checkSpeculatableTasks](#checkSpeculatableTasks)

## Marking Task As Fetching Indirect Result -- `handleTaskGettingResult` Method { #handleTaskGettingResult }

```scala
handleTaskGettingResult(tid: Long): Unit
```

`handleTaskGettingResult` finds [TaskInfo](TaskInfo.md) for `tid` task in taskInfos internal registry and marks it as fetching indirect task result. It then [notifies `DAGScheduler`](DAGScheduler.md#taskGettingResult).

!!! note

    `handleTaskGettingResult` is executed when [`TaskSchedulerImpl` is notified about fetching indirect task result](TaskSchedulerImpl.md#handleTaskGettingResult).

## Registering Running Task -- `addRunningTask` Method { #addRunningTask }

```scala
addRunningTask(tid: Long): Unit
```

`addRunningTask` adds `tid` to runningTasksSet internal registry and [requests the `parent` pool to increase the number of running tasks](Pool.md#increaseRunningTasks) (if defined).

## Unregistering Running Task -- `removeRunningTask` Method { #removeRunningTask }

```scala
removeRunningTask(tid: Long): Unit
```

`removeRunningTask` removes `tid` from runningTasksSet internal registry and [requests the `parent` pool to decrease the number of running task](Pool.md#decreaseRunningTasks) (if defined).

## Checking Speculatable Tasks -- `checkSpeculatableTasks` Method { #checkSpeculatableTasks }

```scala
checkSpeculatableTasks(minTimeToSpeculation: Int): Boolean
```

!!! note

    `checkSpeculatableTasks` is part of the [Schedulable Contract](Schedulable.md#contract).

`checkSpeculatableTasks` checks whether there are speculatable tasks in a `TaskSet`.

!!! note

    `checkSpeculatableTasks` is called when for [任务推测执行](../speculative-execution-of-tasks.md).

If the TaskSetManager is zombie or has a single task in TaskSet, it assumes no speculatable tasks.

The method goes on with the assumption of no speculatable tasks by default.

It computes the minimum number of finished tasks for speculation (as [spark.speculation.quantile](../configuration-properties.md#spark.speculation.quantile) of all the finished tasks).

You should see the DEBUG message in the logs:

```
DEBUG Checking for speculative tasks: minFinished = [minFinishedForSpeculation]
```

It then checks whether the number is equal or greater than the number of tasks completed successfully (using `tasksSuccessful`).

Having done that, it computes the median duration of all the successfully completed tasks (using `taskInfos` internal registry) and task length threshold using the median duration multiplied by [spark.speculation.multiplier](../configuration-properties.md#spark.speculation.multiplier) that has to be equal or less than `100`.

You should see the DEBUG message in the logs:

```
DEBUG Task length threshold for speculation: [threshold]
```

For each task (using `taskInfos` internal registry) that is not marked as successful yet (using `successful`) for which there is only one copy running (using `copiesRunning`) and the task takes more time than the calculated threshold, but it was not in `speculatableTasks` it is assumed *speculatable*.

You should see the following INFO message in the logs:

```
INFO Marking task [index] in stage [taskSet.id] (on [info.host]) as speculatable because it ran more than [threshold] ms
```

The task gets added to the internal `speculatableTasks` collection. The method responds positively.

## `getAllowedLocalityLevel` Internal Method { #getAllowedLocalityLevel }

```scala
getAllowedLocalityLevel(curTime: Long): TaskLocality.TaskLocality
```

`getAllowedLocalityLevel`...FIXME

!!! note

    `getAllowedLocalityLevel` is used exclusively when `TaskSetManager` is requested to [find a task for execution (given a resource offer)](#resourceOffer).

## Finding Task For Execution (Given Resource Offer) -- `resourceOffer` Method { #resourceOffer }

```scala
resourceOffer(
  execId: String,
  host: String,
  maxLocality: TaskLocality): Option[TaskDescription]
```

(only if TaskSetBlacklist is defined) `resourceOffer` requests `TaskSetBlacklist` to check if the input [`execId` executor](TaskSetBlacklist.md#isExecutorBlacklistedForTaskSet) or [`host` node](TaskSetBlacklist.md#isNodeBlacklistedForTaskSet) are blacklisted.

When `TaskSetManager` is a zombie or the resource offer (as executor and host) is blacklisted, `resourceOffer` finds no tasks to execute (and returns no [TaskDescription](TaskDescription.md)).

!!! note

    `resourceOffer` finds a task to schedule for a resource offer when neither `TaskSetManager` is a zombie nor the resource offer is blacklisted.

`resourceOffer` calculates the allowed task locality for task selection. When the input `maxLocality` is not `NO_PREF` task locality, `resourceOffer` getAllowedLocalityLevel (for the current time) and sets it as the current task locality if more localized (specific).

!!! note

    [TaskLocality](TaskSchedulerImpl.md) can be the most localized `PROCESS_LOCAL`, `NODE_LOCAL` through `NO_PREF` and `RACK_LOCAL` to `ANY`.

`resourceOffer` dequeues a task tor execution (given locality information).

If a task (index) is found, `resourceOffer` takes the [Task](Task.md) (from tasks registry).

`resourceOffer` [requests `TaskSchedulerImpl` for the id for the new task](TaskSchedulerImpl.md).

`resourceOffer` increments the number of the copies of the task that are currently running and finds the task attempt number (as the size of taskAttempts entries for the task index).

`resourceOffer` creates a [TaskInfo](TaskInfo.md) that is then registered in taskInfos and taskAttempts.

If the maximum acceptable task locality is not `NO_PREF`, `resourceOffer` [getLocalityIndex](#getLocalityIndex) (using the task's locality) and records it as [currentLocalityIndex](#currentLocalityIndex) with the current time as lastLaunchTime.

`resourceOffer` serializes the task.

!!! note

    `resourceOffer` uses [`SparkEnv` to access the closure `Serializer`](../SparkEnv.md#closureSerializer) and [create an instance thereof](../serializer/Serializer.md#newInstance).

If the task serialization fails, you should see the following ERROR message in the logs:

```text
Failed to serialize task [taskId], not attempting to retry it.
```

`resourceOffer` aborts the `TaskSet` with the following message and reports a `TaskNotSerializableException`.

```text
Failed to serialize task [taskId], not attempting to retry it. Exception during serialization: [exception]
```

`resourceOffer` checks the size of the serialized task. If it is greater than `100` kB, you should see the following WARN message in the logs:

```text
Stage [id] contains a task of very large size ([size] KB). The maximum recommended task size is 100 KB.
```

!!! note

    The size of the serializable task, i.e. `100` kB, is not configurable.

If however the serialization went well and the size is fine too, `resourceOffer` registers the task as running.

You should see the following INFO message in the logs:

```text
Starting [name] (TID [id], [host], executor [id], partition [id], [taskLocality], [size] bytes)
```

For example:

```text
Starting task 1.0 in stage 0.0 (TID 1, localhost, partition 1, PROCESS_LOCAL, 2054 bytes)
```

`resourceOffer` [notifies `DAGScheduler` that the task has been started](DAGScheduler.md#taskStarted).

!!! important

    This is the moment when `TaskSetManager` informs `DAGScheduler` that a task has started.

!!! note

    `resourceOffer` is used exclusively when `TaskSchedulerImpl` is requested to [resourceOfferSingleTaskSet](TaskSchedulerImpl.md#resourceOfferSingleTaskSet).

## Dequeueing Task For Execution (Given Locality Information) -- `dequeueTask` Internal Method { #dequeueTask }

```scala
dequeueTask(execId: String, host: String, maxLocality: TaskLocality): Option[(Int, TaskLocality, Boolean)]
```

`dequeueTask` tries to find the higest task index (meeting localization requirements) using tasks (indices) registered for execution on `execId` executor. If a task is found, `dequeueTask` returns its index, `PROCESS_LOCAL` task locality and the speculative marker disabled.

`dequeueTask` then goes over all the possible [task localities](TaskSchedulerImpl.md#TaskLocality) and checks what locality is allowed given the input `maxLocality`.

`dequeueTask` checks out `NODE_LOCAL`, `NO_PREF`, `RACK_LOCAL` and `ANY` in that order.

For `NODE_LOCAL` `dequeueTask` tries to find the higest task index (meeting localization requirements) using tasks (indices) registered for execution on `host` host and if found returns its index, `NODE_LOCAL` task locality and the speculative marker disabled.

For `NO_PREF` `dequeueTask` tries to find the higest task index (meeting localization requirements) using pendingTasksWithNoPrefs internal registry and if found returns its index, `PROCESS_LOCAL` task locality and the speculative marker disabled.

!!! note

    For `NO_PREF` the task locality is `PROCESS_LOCAL`.

For `RACK_LOCAL` `dequeueTask` [finds the rack for the input `host`](TaskSchedulerImpl.md) and if available tries to find the higest task index (meeting localization requirements) using tasks (indices) registered for execution on the rack. If a task is found, `dequeueTask` returns its index, `RACK_LOCAL` task locality and the speculative marker disabled.

For `ANY` `dequeueTask` tries to find the higest task index (meeting localization requirements) using allPendingTasks internal registry and if found returns its index, `ANY` task locality and the speculative marker disabled.

In the end, when no task could be found, `dequeueTask` dequeueSpeculativeTask and if found returns its index, locality and the speculative marker enabled.

!!! note

    The speculative marker is enabled for a task only when `dequeueTask` did not manage to find a task for the available task localities and did find a speculative task.

!!! note

    `dequeueTask` is used exclusively when `TaskSetManager` is requested to [find a task for execution (given a resource offer)](#resourceOffer).

## Finding Higest Task Index (Not Blacklisted, With No Copies Running and Not Completed Already) -- `dequeueTaskFromList` Internal Method { #dequeueTaskFromList }

```scala
dequeueTaskFromList(
  execId: String,
  host: String,
  list: ArrayBuffer[Int]): Option[Int]
```

`dequeueTaskFromList` takes task indices from the input `list` backwards (from the last to the first entry). For every index `dequeueTaskFromList` checks if it is not blacklisted on the input `execId` executor and `host` and if not, checks that:

* number of the copies of the task currently running is `0`

* the task has not been marked as completed

If so, `dequeueTaskFromList` returns the task index.

If `dequeueTaskFromList` has checked all the indices and no index has passed the checks, `dequeueTaskFromList` returns `None` (to indicate that no index has met the requirements).

!!! note

    `dequeueTaskFromList` is used exclusively when `TaskSetManager` is requested to dequeue a task for execution (given a locality information).

## Finding Tasks (Indices) Registered For Execution on Executor -- `getPendingTasksForExecutor` Internal Method { #getPendingTasksForExecutor }

```scala
getPendingTasksForExecutor(executorId: String): ArrayBuffer[Int]
```

`getPendingTasksForExecutor` finds pending tasks (indices) registered for execution on the input `executorId` executor (in pendingTasksForExecutor internal registry).

!!! note

    `getPendingTasksForExecutor` may find no matching tasks and return an empty collection.

!!! note

    `getPendingTasksForExecutor` is used exclusively when `TaskSetManager` is requested to dequeue a task for execution (given a locality information).

## Finding Tasks (Indices) Registered For Execution on Host -- `getPendingTasksForHost` Internal Method { #getPendingTasksForHost }

```scala
getPendingTasksForHost(host: String): ArrayBuffer[Int]
```

`getPendingTasksForHost` finds pending tasks (indices) registered for execution on the input `host` host (in pendingTasksForHost internal registry).

!!! note

    `getPendingTasksForHost` may find no matching tasks and return an empty collection.

!!! note

    `getPendingTasksForHost` is used exclusively when `TaskSetManager` is requested to dequeue a task for execution (given a locality information).

## Finding Tasks (Indices) Registered For Execution on Rack -- `getPendingTasksForRack` Internal Method { #getPendingTasksForRack }

```scala
getPendingTasksForRack(rack: String): ArrayBuffer[Int]
```

`getPendingTasksForRack` finds pending tasks (indices) registered for execution on the input `rack` rack (in pendingTasksForRack internal registry).

!!! note

    `getPendingTasksForRack` may find no matching tasks and return an empty collection.

!!! note

    `getPendingTasksForRack` is used exclusively when `TaskSetManager` is requested to dequeue a task for execution (given a locality information).

## Scheduling Tasks in TaskSet { #scheduling-tasks }

!!! caution

    FIXME

For each submitted TaskSet, a new `TaskSetManager` is created. The TaskSetManager completely and exclusively owns a TaskSet submitted for execution.

!!! caution

    FIXME A picture with `TaskSetManager` owning TaskSet

!!! caution

    FIXME What component knows about TaskSet and TaskSetManager. Isn't it that TaskSets are *created* by  DAGScheduler while TaskSetManager is used by TaskSchedulerImpl only?

TaskSetManager keeps track of the tasks pending execution per executor, host, rack or with no locality preferences.

## Locality-Aware Scheduling aka Delay Scheduling { #locality-aware-scheduling }

TaskSetManager computes locality levels for the TaskSet for delay scheduling. While computing you should see the following DEBUG in the logs:

```
DEBUG Valid locality levels for [taskSet]:  [levels]
```

!!! caution

    FIXME What's delay scheduling?

## Events { #events }

Once a task has finished, `TaskSetManager` informs [DAGScheduler](DAGScheduler.md#taskEnded).

!!! caution

    FIXME

## Recording Successful Task And Notifying DAGScheduler -- `handleSuccessfulTask` Method { #handleSuccessfulTask }

```scala
handleSuccessfulTask(
  tid: Long,
  result: DirectTaskResult[_]): Unit
```

`handleSuccessfulTask` records the `tid` task as finished, [notifies the `DAGScheduler` that the task has ended](DAGScheduler.md#taskEnded) and attempts to mark the `TaskSet` finished.

!!! note

    `handleSuccessfulTask` is executed after [`TaskSchedulerImpl` has been informed that `tid` task finished successfully (and the task result was deserialized)](TaskSchedulerImpl.md#handleSuccessfulTask).

Internally, `handleSuccessfulTask` finds [TaskInfo](TaskInfo.md) (in taskInfos internal registry) and marks it as `FINISHED`.

It then removes `tid` task from runningTasksSet internal registry.

`handleSuccessfulTask` [notifies `DAGScheduler` that `tid` task ended successfully](DAGScheduler.md#taskEnded) (with the `Task` object from tasks internal registry and the result as `Success`).

At this point, `handleSuccessfulTask` finds the other running task attempts of `tid` task and [requests `SchedulerBackend` to kill them](SchedulerBackend.md#killTask) (since they are no longer necessary now when at least one task attempt has completed successfully). You should see the following INFO message in the logs:

```text
Killing attempt [attemptNumber] for task [id] in stage [id] (TID [id]) on [host] as the attempt [attemptNumber] succeeded on [host]
```

!!! caution

    FIXME Review `taskAttempts`

If `tid` has _not_ yet been recorded as successful, `handleSuccessfulTask` increases tasksSuccessful counter. You should see the following INFO message in the logs:

```text
Finished task [id] in stage [id] (TID [taskId]) in [duration] ms on [host] (executor [executorId]) ([tasksSuccessful]/[numTasks])
```

`tid` task is marked as successful. If the number of task that have finished successfully is exactly the number of the tasks to execute (in the `TaskSet`), the `TaskSetManager` becomes a zombie.

If `tid` task was already recorded as successful, you should _merely_ see the following INFO message in the logs:

```text
Ignoring task-finished event for [id] in stage [id] because task [index] has already completed successfully
```

Ultimately, `handleSuccessfulTask` attempts to mark the `TaskSet` finished.

!!! note

    `handleSuccessfulTask` is used exclusively when `TaskSchedulerImpl` is requested to [handleSuccessfulTask](TaskSchedulerImpl.md#handleSuccessfulTask).

## Attempting to Mark TaskSet Finished -- `maybeFinishTaskSet` Internal Method { #maybeFinishTaskSet }

```scala
maybeFinishTaskSet(): Unit
```

`maybeFinishTaskSet` [notifies `TaskSchedulerImpl` that a `TaskSet` has finished](TaskSchedulerImpl.md#taskSetFinished) when there are no other running tasks and the TaskSetManager is not in zombie state.

## Retrying Tasks on Failure { #task-retries }

!!! caution

    FIXME

Up to [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures) attempts

## Task retries and `spark.task.maxFailures`

When you start Spark program you set up [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures) for the number of failures that are acceptable until `TaskSetManager` gives up and marks a job failed.

!!! tip

    In Spark shell with local master, [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures) is fixed to `1` and you need to use [local-with-retries master](../local/index.md) to change it to some other value.

In the following example, you are going to execute a job with two partitions and keep one failing at all times (by throwing an exception). The aim is to learn the behavior of retrying task execution in a stage in TaskSet. You will only look at a single task execution, namely `0.0`.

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

## Aborting TaskSet -- `abort` Method { #abort }

```scala
abort(
  message: String,
  exception: Option[Throwable] = None): Unit
```

`abort` informs [`DAGScheduler` that the `TaskSet` has been aborted](DAGScheduler.md#taskSetFailed).

!!! caution

    FIXME image with DAGScheduler call

The TaskSetManager enters zombie state.

In the end, `abort` attempts to mark the `TaskSet` finished.

`abort` is used when:

* `TaskResultGetter` is requested to [enqueueSuccessfulTask](TaskResultGetter.md#enqueueSuccessfulTask) (that has failed)

* `TaskSchedulerImpl` is requested to [cancelTasks](TaskSchedulerImpl.md#cancelTasks) and [error](TaskSchedulerImpl.md)

* `TaskSetManager` is requested to [resourceOffer](#resourceOffer), abortIfCompletelyBlacklisted, canFetchMoreResults, and handleFailedTask

* `DriverEndpoint` is requested to [launch tasks on executors](DriverEndpoint.md#launchTasks)

## Getting Notified that Task Failed -- `handleFailedTask` Method { #handleFailedTask }

```scala
handleFailedTask(
  tid: Long,
  state: TaskState,
  reason: TaskFailedReason): Unit
```

`handleFailedTask` finds [TaskInfo](TaskInfo.md) of `tid` task in taskInfos internal registry and simply quits if the task is already marked as failed or killed.

**TaskSetManager Gets Notified that Task Has Failed**

![](../images/TaskSetManager-handleFailedTask.png)

!!! note

    `handleFailedTask` is executed after [`TaskSchedulerImpl` has been informed that `tid` task failed](TaskSchedulerImpl.md#handleFailedTask) or an executor was lost. In either case, tasks could not finish successfully or could not report their status back.

`handleFailedTask` unregisters `tid` task from the internal registry of running tasks and then [marks the corresponding `TaskInfo` as finished](TaskInfo.md#markFinished) (passing in the input `state`).

`handleFailedTask` decrements the number of the running copies of `tid` task (in copiesRunning internal registry).

!!! note

    With [任务推测执行](../speculative-execution-of-tasks.md) enabled, there can be many copies of a task running simultaneuosly.

`handleFailedTask` uses the following pattern as the reason of the failure:

```
Lost task [id] in stage [taskSetId] (TID [tid], [host], executor [executorId]): [reason]
```

`handleFailedTask` then calculates the failure exception per the input `reason` (follow the links for more details):

* FetchFailed
* ExceptionFailure
* ExecutorLostFailure
* other TaskFailedReasons

!!! note

    Description of how the final failure exception is "computed" was moved to respective sections below to make the reading slightly more pleasant and comprehensible.

`handleFailedTask` [informs `DAGScheduler` that `tid` task has ended](DAGScheduler.md#taskEnded) (passing on the `Task` instance from tasks internal registry, the input `reason`, `null` result, calculated `accumUpdates` per failure, and the [TaskInfo](TaskInfo.md)).

!!! important

    This is the moment when `TaskSetManager` informs `DAGScheduler` that a task has ended.

If `tid` task has already been marked as completed (in successful internal registry) you should see the following INFO message in the logs:

```text
Task [id] in stage [id] (TID [tid]) failed, but the task will not be re-executed (either because the task failed with a shuffle data fetch failure, so the previous stage needs to be re-run, or because a different copy of the task has already succeeded).
```

!!! tip

    Read up on [任务推测执行](../speculative-execution-of-tasks.md) to find out why a single task could be executed multiple times.

If however `tid` task was not recorded as completed, `handleFailedTask` records it as pending.

If the `TaskSetManager` is not a zombie and the task failed `reason` should be counted towards the maximum number of times the task is allowed to fail before the stage is aborted (i.e. `TaskFailedReason.countTowardsTaskFailures` attribute is enabled), the optional [`TaskSetBlacklist` is notified](TaskSetBlacklist.md#updateBlacklistForFailedTask) (passing on the host, executor and the task's index). `handleFailedTask` then increments the number of failures for `tid` task and checks if the number of failures is equal or greater than the [allowed number of task failures per `TaskSet`](#maxTaskFailures) (as defined when the [`TaskSetManager` was created](#creating-instance)).

If so, i.e. the number of task failures of `tid` task reached the maximum value, you should see the following ERROR message in the logs:

```
ERROR Task [id] in stage [id] failed [maxTaskFailures] times; aborting job
```

And `handleFailedTask` aborts the `TaskSet` with the following message and then quits:

```
Task [index] in stage [id] failed [maxTaskFailures] times, most recent failure: [failureReason]
```

In the end (except when the number of failures of `tid` task grew beyond the acceptable number), `handleFailedTask` attempts to mark the `TaskSet` as finished.

!!! note

    `handleFailedTask` is used when:

    * `TaskSchedulerImpl` is requested to [handle a failed task](TaskSchedulerImpl.md#handleFailedTask)

    * `TaskSetManager` is requested to handle a successful task and handle a lost executor

### `FetchFailed` TaskFailedReason { #handleFailedTask-FetchFailed }

For `FetchFailed` you should see the following WARN message in the logs:

```
WARN Lost task [id] in stage [id] (TID [tid], [host], executor [id]): [reason]
```

Unless `tid` has already been marked as successful (in successful internal registry), it becomes so and the number of successful tasks in `TaskSet` gets increased.

The `TaskSetManager` enters zombie state.

The failure exception is empty.

### `ExceptionFailure` TaskFailedReason { #handleFailedTask-ExceptionFailure }

For `ExceptionFailure`, `handleFailedTask` checks if the exception is of type `NotSerializableException`. If so, you should see the following ERROR message in the logs:

```
ERROR Task [id] in stage [id] (TID [tid]) had a not serializable result: [description]; not retrying
```

And `handleFailedTask` aborts the `TaskSet` and then quits.

Otherwise, if the exception is not of type `NotSerializableException`, `handleFailedTask` accesses accumulators and calculates whether to print the WARN message (with the failure reason) or the INFO message.

If the failure has already been reported (and is therefore a duplication), [spark.logging.exceptionPrintInterval](../configuration-properties.md) is checked before reprinting the duplicate exception in its entirety.

For full printout of the `ExceptionFailure`, the following WARN appears in the logs:

```
WARN Lost task [id] in stage [id] (TID [tid], [host], executor [id]): [reason]
```

Otherwise, the following INFO appears in the logs:

```
INFO Lost task [id] in stage [id] (TID [tid]) on [host], executor [id]: [className] ([description]) [duplicate [dupCount]]
```

The exception in `ExceptionFailure` becomes the failure exception.

### `ExecutorLostFailure` TaskFailedReason { #handleFailedTask-ExecutorLostFailure }

For `ExecutorLostFailure` if not `exitCausedByApp`, you should see the following INFO in the logs:

```
INFO Task [tid] failed because while it was being computed, its executor exited for a reason unrelated to the task. Not counting this failure towards the maximum number of failures for the task.
```

The failure exception is empty.

### Other TaskFailedReasons { #handleFailedTask-TaskFailedReason }

For the other TaskFailedReasons, you should see the following WARN message in the logs:

```
WARN Lost task [id] in stage [id] (TID [tid], [host], executor [id]): [reason]
```

The failure exception is empty.

## Registering Task As Pending Execution (Per Preferred Locations) -- `addPendingTask` Internal Method { #addPendingTask }

```scala
addPendingTask(index: Int): Unit
```

`addPendingTask` registers a `index` task in the pending-task lists that the task should be eventually scheduled to (per its preferred locations).

Internally, `addPendingTask` takes the [preferred locations of the task](Task.md#preferredLocations) (given `index`) and registers the task in the internal pending-task registries for every preferred location:

* pendingTasksForExecutor when the [TaskLocation](TaskLocation.md) is `ExecutorCacheTaskLocation`.
* pendingTasksForHost for the hosts of a [TaskLocation](TaskLocation.md).
* pendingTasksForRack for the [racks from  `TaskSchedulerImpl` per the host](TaskSchedulerImpl.md) (of a [TaskLocation](TaskLocation.md)).

For a [TaskLocation](TaskLocation.md) being `HDFSCacheTaskLocation`, `addPendingTask` [requests `TaskSchedulerImpl` for the executors on the host](TaskSchedulerImpl.md) (of a preferred location) and registers the task in pendingTasksForExecutor for every executor (if available).

You should see the following INFO message in the logs:

```
INFO Pending task [index] has a cached location at [host] , where there are executors [executors]
```

When `addPendingTask` could not find executors for a `HDFSCacheTaskLocation` preferred location, you should see the following DEBUG message in the logs:

```
DEBUG Pending task [index] has a cached location at [host] , but there are no executors alive there.
```

If the task has no location preferences, `addPendingTask` registers it in pendingTasksWithNoPrefs.

`addPendingTask` always registers the task in allPendingTasks.

!!! note

    `addPendingTask` is used immediatelly when `TaskSetManager` [is created](#creating-instance) and later when handling a task failure or lost executor.

## Re-enqueuing ShuffleMapTasks (with no ExternalShuffleService) and Reporting All Running Tasks on Lost Executor as Failed -- `executorLost` Method { #executorLost }

```scala
executorLost(execId: String, host: String, reason: ExecutorLossReason): Unit
```

`executorLost` re-enqueues all the [ShuffleMapTasks](ShuffleMapTask.md) that have completed already on the lost executor (when [external shuffle service](../external-shuffle-service/index.md) is not in use) and reports all currently-running tasks on the lost executor as failed.

!!! note

    `executorLost` is part of the [Schedulable contract](Schedulable.md#contract) that [`TaskSchedulerImpl` uses to inform `TaskSetManagers` about lost executors](TaskSchedulerImpl.md#removeExecutor).

!!! note

    Since `TaskSetManager` manages execution of the tasks in a single [TaskSet](TaskSet.md), when an executor gets lost, the affected tasks that have been running on the failed executor need to be re-enqueued. `executorLost` is the mechanism to "announce" the event to all `TaskSetManagers`.

Internally, `executorLost` first checks whether the tasks are [ShuffleMapTasks](ShuffleMapTask.md) and whether an [external shuffle service](../external-shuffle-service/index.md) is enabled (that could serve the map shuffle outputs in case of failure).

!!! note

    `executorLost` checks out the first task in tasks as it is assumed the other belong to the same stage. If the task is a [ShuffleMapTask](ShuffleMapTask.md), the entire [TaskSet](#taskSet) is for a [ShuffleMapStage](ShuffleMapStage.md).

!!! note

    `executorLost` uses [`SparkEnv` to access the current `BlockManager`](../SparkEnv.md#blockManager) and finds out whether an [external shuffle service is enabled](../storage/BlockManager.md#externalShuffleServiceEnabled) or not (based on [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) configuration property).

If `executorLost` is indeed due to an executor lost that executed tasks for a [ShuffleMapStage](ShuffleMapStage.md) (that this `TaskSetManager` manages) and no external shuffle server is enabled, `executorLost` finds all the tasks that were scheduled on this lost executor and marks the ones that were already successfully completed as not executed yet.

!!! note

    `executorLost` uses records every tasks on the lost executor in successful (as `false`) and decrements [copiesRunning copiesRunning](#copiesRunning copiesRunning), and tasksSuccessful for every task.

`executorLost` registers every task as pending execution (per preferred locations) and [informs `DAGScheduler` that the tasks (on the lost executor) have ended](DAGScheduler.md#taskEnded) (with [Resubmitted](DAGScheduler.md#handleTaskCompletion-Resubmitted) reason).

!!! note

    `executorLost` uses [`TaskSchedulerImpl` to access the `DAGScheduler`](TaskSchedulerImpl.md). `TaskSchedulerImpl` is given when the [`TaskSetManager` was created](#creating-instance).

Regardless of whether this `TaskSetManager` manages `ShuffleMapTasks` or not (it could also manage [ResultTasks](ResultTask.md)) and whether the external shuffle service is used or not, `executorLost` finds all currently-running tasks on this lost executor and reports them as failed (with the task state `FAILED`).

!!! note

    `executorLost` finds out if the reason for the executor lost is due to application fault, i.e. assumes ``ExecutorExited``'s exit status as the indicator, `ExecutorKilled` for non-application's fault and any other reason is an application fault.

`executorLost` [recomputes locality preferences](#recomputeLocality).

## <span id="canFetchMoreResults"> Checking Available Memory For More Task Results

```scala
canFetchMoreResults(
  size: Long): Boolean
```

`canFetchMoreResults` checks whether there is enough memory to fetch the result of a task.

Internally, `canFetchMoreResults` increments the internal totalResultSize with the input `size` (which is the size of the result of a task) and increments the internal calculatedTasks.

If the current internal totalResultSize is bigger than the [maximum result size](../configuration-properties.md), `canFetchMoreResults` prints out the following ERROR message to the logs:

```text
Total size of serialized results of [calculatedTasks] tasks ([totalResultSize]) is bigger than spark.driver.maxResultSize ([maxResultSize])
```

In the end, `canFetchMoreResults` aborts the [TaskSet](#taskSet) and returns `false`.

Otherwise, `canFetchMoreResults` returns `true`.

`canFetchMoreResults` is used when `TaskResultGetter` is requested to [enqueue a successful task](TaskResultGetter.md#enqueueSuccessfulTask).
-->

# ShuffleMapTask { #shufflemaptask }

`ShuffleMapTask` 是一种生成 [MapStatus](MapStatus.md) 的 [Task](Task.md)，即 `Task[MapStatus]`。

`ShuffleMapTask` 是两种 [Task](Task.md) 之一。[执行](#runTask)时，`ShuffleMapTask` 在 [RDD 分区](#partition)的记录上执行[序列化的任务代码](#taskBinary)，把结果写入 [shuffle 系统](../shuffle/ShuffleManager.md)，并返回一个 [MapStatus](MapStatus.md)，其中包含 [BlockManager](../storage/BlockManager.md) 以及生成的 shuffle 数据块的估计大小。

![ShuffleMapTask 与 DAGScheduler](../images/scheduler/ShuffleMapTask.png)

## 创建实例 { #creating-instance }

创建 `ShuffleMapTask` 需要以下参数：

* <span id="stageId"> 阶段 ID
* <span id="stageAttemptId"> 阶段尝试 ID
* [包含序列化后的任务二进制数据的广播变量](#taskBinary)
* <span id="partition"> [Partition](../rdd/Partition.md)
* <span id="locs"> [TaskLocation](TaskLocation.md)
* <span id="localProperties"> [本地属性](../SparkContext.md#localProperties)
* <span id="serializedTaskMetrics"> 序列化后的任务指标
* <span id="jobId"> [作业 ID](ActiveJob.md)（默认值：`None`）
* <span id="appId"> 应用程序 ID（默认值：`None`）
* <span id="appAttemptId"> 应用程序尝试 ID（默认值：`None`）
* [isBarrier](#isBarrier) 标志

请求 `DAGScheduler` [为 ShuffleMapStage 所有缺失的分区提交任务](DAGScheduler.md#submitMissingTasks)时，会创建 `ShuffleMapTask`。

### isBarrier 标志 { #isBarrier }

[创建](#creating-instance) `ShuffleMapTask` 时可以传入 `isBarrier` 标志。如果没有传入，`isBarrier` 默认为禁用，即 `false`。

`isBarrier` 标志会传给父类 [Task](Task.md#isBarrier)。

### <span id="taskBinary"> 序列化的任务二进制数据 { #serialized-task-binary }

```scala
taskBinary: Broadcast[Array[Byte]]
```

`ShuffleMapTask` 会收到一个[广播变量](../broadcast-variables/index.md)，其中引用了序列化的任务二进制数据。

[runTask](#runTask) 要求序列化的任务二进制数据是由 [RDD](../rdd/RDD.md) 和 [ShuffleDependency](../rdd/ShuffleDependency.md) 组成的元组。

## <span id="preferredLocations"><span id="preferredLocs">  首选位置 { #preferred-locations }

??? note "签名"

    ```scala
    preferredLocations: Seq[TaskLocation]
    ```

    `preferredLocations` 是 [Task](Task.md#preferredLocations) 抽象的一部分。

`preferredLocations` 返回内部属性 `preferredLocs`。

`ShuffleMapTask` 把给定 [locs](#locs) 中的 [TaskLocation](TaskLocation.md) 去重后记录下来。唯一的规则是：如果未定义 `locs`，首选位置列表就为空，即任务没有位置偏好。

`ShuffleMapTask` 在[创建](#creating-instance)时初始化内部属性 `preferredLocs`。

## <span id="runTask"> 运行任务 { #running-task }

??? note "签名"

    ```scala
    runTask(
      context: TaskContext): MapStatus
    ```

    `runTask` 是 [Task](Task.md#runTask) 抽象的一部分。

![运行 ShuffleMapTask](../images/ShuffleMapTask-runTask.png)

`runTask` 在 [RDD 分区](#partition)的记录上执行[序列化的任务代码](#taskBinary)，把执行结果（即 *记录*）写入 [shuffle 系统](../shuffle/ShuffleManager.md)，并返回一个 [MapStatus](MapStatus.md)，其中包含 [BlockManager](../storage/BlockManager.md) 以及生成的 shuffle 数据块的估计大小。

在内部，`runTask` 从 [SparkEnv](../SparkEnv.md) 获取一个新的[闭包序列化器](../SparkEnv.md#closureSerializer)实例，并请求它把[序列化的任务代码](#taskBinary)[反序列化](../serializer/Serializer.md#deserialize)为由 [RDD](../rdd/RDD.md) 和 [ShuffleDependency](../rdd/ShuffleDependency.md) 组成的元组。

`runTask` 统计反序列化的[线程](Task.md#_executorDeserializeTime)耗时和 [CPU](Task.md#_executorDeserializeCpuTime) 耗时。

`runTask` 从 [SparkEnv](../SparkEnv.md) 获取 [ShuffleManager](../SparkEnv.md#shuffleManager)，再从中获取与该 [ShuffleHandle](../rdd/ShuffleDependency.md#shuffleHandle) 和[分区](Task.md#partitionId)对应的 [ShuffleWriter](../shuffle/ShuffleManager.md#getWriter)。

然后，`runTask` 从 [RDD](#rdd) 获取该[分区](#partition)的[记录](../rdd/RDD.md#iterator)，并请求 `ShuffleWriter` 把它们[写出](../shuffle/ShuffleWriter.md#write)到 shuffle 系统。

最后，`runTask` 调用 `ShuffleWriter` 的 [stop](../shuffle/ShuffleWriter.md#stop)，并将 `success` 标志设为 `true`，然后返回 [shuffle map 输出状态](MapStatus.md)。

!!! note
    在 ``Task`` 及其对应 RDD 的生命周期中，正是在这一刻[计算 RDD 分区](../rdd/index.md#iterator)，分区随之在 executor 上变成一串记录，即真正的数据。

如果出现任何异常，`runTask` 会调用 `ShuffleWriter` 的 [stop](../shuffle/ShuffleWriter.md#stop)，并将 `success` 标志设为 `false`，然后重新抛出该异常。

如果无法[停止](../shuffle/ShuffleWriter.md#stop) `ShuffleWriter`，`runTask` 还可能记录如下 DEBUG 日志。

```text
Could not stop writer
```

## 日志 { #logging }

为 `org.apache.spark.scheduler.ShuffleMapTask` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.ShuffleMapTask.name = org.apache.spark.scheduler.ShuffleMapTask
logger.ShuffleMapTask.level = all
```

参见[日志](../spark-logging.md)。

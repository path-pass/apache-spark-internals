# TaskDescription { #taskdescription }

`TaskDescription` 是 [Task](Task.md) 的元数据。

## 创建实例 { #creating-instance }

创建 `TaskDescription` 需要以下参数：

* <span id="taskId"> 任务 ID
* <span id="attemptNumber"> 任务尝试编号
* <span id="executorId"> Executor ID
* [任务名称](#name)
* <span id="index"> 任务在 [TaskSet](TaskSet.md) 中的索引
* <span id="partitionId"> 分区 ID
* <span id="addedFiles"> 添加的文件（`Map[String, Long]`）
* <span id="addedJars"> 添加的 JAR 文件（`Map[String, Long]`）
* <span id="properties"> `Properties`
* [资源](#resources)
* <span id="serializedTask"> 序列化后的任务（`ByteBuffer`）

以下情况会创建 `TaskDescription`：

* 请求 `TaskSetManager` [根据资源 offer 查找可执行的任务](TaskSetManager.md#resourceOffer)时

### 资源 { #resources }

```scala
resources: Map[String, ResourceInformation]
```

[创建](#creating-instance) `TaskDescription` 时会传入资源。

这些资源要么在调用 `TaskSetManager` 的 [resourceOffer](TaskSetManager.md#resourceOffer) 和 [prepareLaunchingTask](TaskSetManager.md#prepareLaunchingTask) 时指定，要么[从字节中解码](#deserializeResources)得到。

## <span id="toString"> 文本表示 { #text-representation }

```scala
toString: String
```

`toString` 按如下格式使用 [taskId](#taskId) 和 [index](#index)：

```text
TaskDescription(TID=[taskId], index=[index])
```

## <span id="decode"> 从序列化格式解码 TaskDescription { #decoding-taskdescription-from-serialized-format }

```scala
decode(
  byteBuffer: ByteBuffer): TaskDescription
```

`decode` 只是从序列化格式（`ByteBuffer`）中解码出（即 <<creating-instance, 创建>>）一个 `TaskDescription`。

在内部，`decode`……FIXME

以下情况会使用 `decode`：

* 请求 `CoarseGrainedExecutorBackend` CoarseGrainedExecutorBackend.md#LaunchTask[处理 LaunchTask 消息] 时

* 请求 Spark on Mesos 的 `MesosExecutorBackend` spark-on-mesos:spark-executor-backends-MesosExecutorBackend.md#launchTask[启动任务] 时

## <span id="encode"> 把 TaskDescription 编码为序列化格式 { #encoding-taskdescription-to-serialized-format }

```scala
encode(
  taskDescription: TaskDescription): ByteBuffer
```

`encode` 只是把 `TaskDescription` 编码为序列化格式 `ByteBuffer`。

在内部，`encode`……FIXME

以下情况会使用 `encode`：

* 调用 `CoarseGrainedSchedulerBackend` 中 `DriverEndpoint` 的 [launchTasks](DriverEndpoint.md#launchTasks) 时

## <span id="name"> 任务名称 { #task-name }

任务[名称](#name)的格式如下：

```text
task [taskID] in stage [taskSetID]
```

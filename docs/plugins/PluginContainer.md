# PluginContainer { #plugincontainer }

`PluginContainer` 是对[插件容器](#implementations)的[抽象](#contract)，插件容器可以为 driver 和 executor [注册指标](#registerMetrics)。

使用 [apply](#apply) 方法为 driver 和 executor 创建 `PluginContainer`。

## 契约 { #contract }

### <span id="onTaskFailed"> 监听任务失败 { #listening-to-task-failures }

```scala
onTaskFailed(
  failureReason: TaskFailedReason): Unit
```

仅用于 [ExecutorPluginContainer](ExecutorPluginContainer.md)

可能的 `TaskFailedReason`：

* `TaskKilledException`
* `TaskKilled`
* `FetchFailed`
* `TaskCommitDenied`
* `ExceptionFailure`

以下情况会使用：

* 调用 `TaskRunner` 的 [run](../executor/TaskRunner.md#run) 时（且任务失败）

### <span id="onTaskStart"> 监听任务开始 { #listening-to-task-start }

```scala
onTaskStart(): Unit
```

仅用于 [ExecutorPluginContainer](ExecutorPluginContainer.md)

以下情况会使用：

* 调用 `TaskRunner` 的 [run](../executor/TaskRunner.md#run) 时（且任务刚刚开始）

### <span id="onTaskSucceeded"> 监听任务成功 { #listening-to-task-success }

```scala
onTaskSucceeded(): Unit
```

仅用于 [ExecutorPluginContainer](ExecutorPluginContainer.md)

以下情况会使用：

* 调用 `TaskRunner` 的 [run](../executor/TaskRunner.md#run) 时（且任务已成功完成）

### <span id="registerMetrics"> 注册指标 { #registering-metrics }

```scala
registerMetrics(
  appId: String): Unit
```

为[应用程序 ID](../SparkContext.md#applicationId) 注册指标

仅用于 [DriverPluginContainer](DriverPluginContainer.md)

以下情况会使用：

* 创建 [SparkContext](../SparkContext.md) 时

### <span id="shutdown"> 关闭 { #shutdown }

```scala
shutdown(): Unit
```

以下情况会使用：

* 调用 `SparkContext` 的 [stop](../SparkContext.md#stop) 时
* 调用 `Executor` 的 [stop](../executor/Executor.md#stop) 时

## 实现 { #implementations }

??? note "密封抽象类"
    `PluginContainer` 是一个 Scala **密封抽象类（sealed abstract class）**，这意味着它的所有实现都位于同一个编译单元（单个文件）中。

* [DriverPluginContainer](DriverPluginContainer.md)
* [ExecutorPluginContainer](ExecutorPluginContainer.md)

## <span id="apply"> 创建 PluginContainer { #creating-plugincontainer }

```scala
// the driver
apply(
  sc: SparkContext,
  resources: java.util.Map[String, ResourceInformation]): Option[PluginContainer]
// executors
apply(
  env: SparkEnv,
  resources: java.util.Map[String, ResourceInformation]): Option[PluginContainer]
// private helper
apply(
  ctx: Either[SparkContext, SparkEnv],
  resources: java.util.Map[String, ResourceInformation]): Option[PluginContainer]
```

`apply` 根据第一个参数的类型创建 `PluginContainer`:参数为 [SparkContext](../SparkContext.md) 时为 driver 创建，参数为 [SparkEnv](../SparkEnv.md) 时为 executor 创建。

`apply` 首先加载配置属性 [spark.plugins](../configuration-properties.md#spark.plugins) 所定义的 [SparkPlugin](SparkPlugin.md)。

只有至少加载了一个插件时，`apply` 才会创建 [DriverPluginContainer](DriverPluginContainer.md) 或 [ExecutorPluginContainer](ExecutorPluginContainer.md)。

以下情况会使用 `apply`：

* [创建](../SparkContext.md#PluginContainer) `SparkContext` 时
* [创建](../executor/Executor.md#plugins) `Executor` 时

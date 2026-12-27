# DriverPlugin { #driverplugin }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`DriverPlugin` 是 [SparkPlugin](SparkPlugin.md) 在 driver 端的组件的[抽象](#contract)。

`DriverPlugin` 是一个 Java 接口，所有方法都有默认实现，插件只需覆盖用到的方法。

## 契约 { #contract }

### 初始化 { #init }

```java
Map<String, String> init(
  SparkContext sc,
  PluginContext pluginContext)
```

初始化插件。返回的键值对会传给 executor 端组件的 [init](ExecutorPlugin.md#init) 方法。

默认返回空的 `Map`。

`init` 在 [TaskScheduler](../scheduler/TaskScheduler.md) 初始化之前调用，此时许多子系统尚未就绪。它会阻塞 driver 的初始化，因此应避免在其中执行耗时操作。

创建 [DriverPluginContainer](DriverPluginContainer.md) 时使用 `init`。

### 注册指标 { #registerMetrics }

```java
void registerMetrics(
  String appId,
  PluginContext pluginContext)
```

把插件的指标注册到 `pluginContext` 的 `MetricRegistry` 中。默认什么都不做。

此时应用程序 ID 已经确定。在该方法之后注册的指标，不保证能够生效。

[DriverPluginContainer](DriverPluginContainer.md) 注册指标时使用 `registerMetrics`。

### 接收消息 { #receive }

```java
Object receive(
  Object message) throws Exception
```

处理 executor 端组件发来的消息。返回值会作为应答发回给 executor（如果对方需要应答）。

默认抛出 `UnsupportedOperationException`。

实现应保证线程安全。所有插件共用 RPC 分发线程，因此应避免执行耗时操作。

### 关闭 { #shutdown }

```java
void shutdown()
```

通知插件：Spark 应用程序正在关闭。默认什么都不做。

不建议在其中使用 Spark 的功能（例如发送 RPC 消息）。

[DriverPluginContainer](DriverPluginContainer.md) 关闭时使用 `shutdown`。

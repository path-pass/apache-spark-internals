# ExecutorPlugin { #executorplugin }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`ExecutorPlugin` 是 [SparkPlugin](SparkPlugin.md) 在 executor 端的组件的[抽象](#contract)。

`ExecutorPlugin` 是一个 Java 接口，所有方法默认什么都不做，插件只需覆盖用到的方法。

## 契约 { #contract }

### 初始化 { #init }

```java
void init(
  PluginContext ctx,
  Map<String, String> extraConf)
```

初始化插件。`extraConf` 是该插件的额外配置，来自 driver 端组件的 [init](DriverPlugin.md#init) 方法返回的键值对。没有额外配置时，为空的 `Map`。

`init` 会阻塞 executor 的初始化，直到返回为止。插件的指标应在该方法中注册，之后注册的指标不保证能够生效。

创建 [ExecutorPluginContainer](ExecutorPluginContainer.md) 时使用 `init`。

### 关闭 { #shutdown }

```java
void shutdown()
```

清理并终止插件。`shutdown` 会阻塞 executor 的关闭。

[ExecutorPluginContainer](ExecutorPluginContainer.md) 关闭时使用 `shutdown`。

### 任务开始 { #onTaskStart }

```java
void onTaskStart()
```

在任务运行之前调用，与任务使用同一个线程。可以通过 `TaskContext.get` 获取任务的信息。

每个开始运行的任务都会调用该方法（开始运行前就被杀死的任务除外），因此应避免执行耗时操作。抛出的异常只会记录到日志中，不会使作业失败。

### 任务成功 { #onTaskSucceeded }

```java
void onTaskSucceeded()
```

任务成功完成后调用。即使 [onTaskStart](#onTaskStart) 抛出了异常，仍会调用该方法。

### 任务失败 { #onTaskFailed }

```java
void onTaskFailed(
  TaskFailedReason failureReason)
```

任务失败、被杀死或提交被拒绝时调用，并传入原因。

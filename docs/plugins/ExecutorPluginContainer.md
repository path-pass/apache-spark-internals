# ExecutorPluginContainer { #executorplugincontainer }

`ExecutorPluginContainer` 是供 [Executor](../executor/Executor.md#plugins) 使用的 [PluginContainer](PluginContainer.md)。

## 创建实例 { #creating-instance }

创建 `ExecutorPluginContainer` 需要以下参数：

* <span id="env"> [SparkEnv](../SparkEnv.md)
* <span id="resources"> 资源（`Map[String, ResourceInformation]`）
* <span id="plugins"> [SparkPlugin](SparkPlugin.md)

以下情况会创建 `ExecutorPluginContainer`：

* 使用 `PluginContainer` 工具为 [Executor](../executor/Executor.md#plugins) [创建 PluginContainer](PluginContainer.md#apply) 时

## <span id="executorPlugins"> ExecutorPlugins { #executorplugins }

`ExecutorPluginContainer` 在[创建](#creating-instance)时[初始化](#initialization)内部注册表 `executorPlugins`，其中保存 [ExecutorPlugin](ExecutorPlugin.md)。

### 初始化 { #initialization }

`executorPlugins` 在 [SparkConf](../SparkEnv.md#conf) 中查找所有带 `spark.plugins.internal.conf.` 前缀的配置属性，作为给定 [SparkPlugin](#plugins) 中每个 [ExecutorPlugin](SparkPlugin.md#executorPlugin) 的额外配置。

对于给定的各个 [SparkPlugin](#plugins)，如果某个 `SparkPlugin` 定义了 [ExecutorPlugin](SparkPlugin.md#executorPlugin)，`executorPlugins` 就会创建一个 [PluginContextImpl](PluginContextImpl.md)，然后调用 `ExecutorPlugin` 的 [init](ExecutorPlugin.md#init)，传入该 `PluginContextImpl` 和额外配置，最后调用 `PluginContextImpl` 的 [registerMetrics](PluginContextImpl.md#registerMetrics)。

最后，`executorPlugins` 会为每个 `ExecutorPlugin` 记录如下 INFO 日志：

```text
Initialized executor component for plugin [name].
```

## 日志 { #logging }

为 `org.apache.spark.internal.plugin.ExecutorPluginContainer` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.internal.plugin.ExecutorPluginContainer=ALL
```

参见[日志](../spark-logging.md)。

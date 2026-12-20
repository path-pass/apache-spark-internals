# DriverPluginContainer { #driverplugincontainer }

`DriverPluginContainer` 是一个 [PluginContainer](PluginContainer.md)。

## 创建实例 { #creating-instance }

创建 `DriverPluginContainer` 需要以下参数：

* <span id="sc"> [SparkContext](../SparkContext.md)
* <span id="resources"> 资源（`Map[String, ResourceInformation]`）
* <span id="plugins"> [SparkPlugin](SparkPlugin.md)

以下情况会创建 `DriverPluginContainer`：

* 使用 `PluginContainer` 工具获取 [PluginContainer](PluginContainer.md#apply) 时（[SparkContext](../SparkContext-creating-instance-internals.md#PluginContainer) 启动时）

## <span id="registerMetrics"> 注册指标 { #registering-metrics }

```scala
registerMetrics(
  appId: String): Unit
```

`registerMetrics` 是 [PluginContainer](PluginContainer.md#registerMetrics) 抽象的一部分。

对于每个 [driver 插件](#driverPlugins)，`registerMetrics` 都会请求该插件[注册指标](DriverPlugin.md#registerMetrics)，并请求与之关联的 [PluginContextImpl](PluginContextImpl.md) 也[注册指标](PluginContextImpl.md#registerMetrics)。

## 日志 { #logging }

为 `org.apache.spark.internal.plugin.DriverPluginContainer` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.internal.plugin.DriverPluginContainer=ALL
```

参见[日志](../spark-logging.md)。

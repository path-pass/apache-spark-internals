# PluginContextImpl { #plugincontextimpl }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`PluginContextImpl` 是 `PluginContext` 的实现，为 [DriverPlugin](DriverPlugin.md) 和 [ExecutorPlugin](ExecutorPlugin.md) 提供运行环境的信息，以及向 driver 发送消息的能力。

## 创建实例 { #creating-instance }

创建 `PluginContextImpl` 需要以下参数：

* <span id="pluginName"> 插件名称（[SparkPlugin](SparkPlugin.md) 的类名）
* <span id="rpcEnv"> [RpcEnv](../rpc/RpcEnv.md)
* <span id="metricsSystem"> [MetricsSystem](../metrics/MetricsSystem.md)
* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="executorID"> Executor ID
* <span id="resources"> 可用的资源（`java.util.Map[String, ResourceInformation]`）

创建以下对象时，会为每个提供了对应端（driver 或 executor）组件的插件创建一个 `PluginContextImpl`：

* [DriverPluginContainer](DriverPluginContainer.md)
* [ExecutorPluginContainer](ExecutorPluginContainer.md)

## MetricRegistry { #metricRegistry }

`PluginContextImpl` 创建时，会创建一个 `MetricRegistry`（Dropwizard Metrics），供插件注册自己的指标。

## 注册指标 { #registerMetrics }

```scala
registerMetrics(): Unit
```

如果 [MetricRegistry](#metricRegistry) 不为空，`registerMetrics` 会把它作为一个指标源（`PluginMetricsSource`）注册到 [MetricsSystem](#metricsSystem)，名称为 `plugin.[pluginName]`。

以下情况会使用 `registerMetrics`：

* [DriverPluginContainer](DriverPluginContainer.md) 注册指标时
* 创建 [ExecutorPluginContainer](ExecutorPluginContainer.md) 时（在插件的 [init](ExecutorPlugin.md#init) 之后）

## 与 driver 通信 { #driverEndpoint }

`PluginContextImpl` 在首次使用时查找 driver 上的 `PluginEndpoint`，并通过它把消息交给 [DriverPlugin](DriverPlugin.md#receive) 处理：

* <span id="send"> `send`：发送消息，不等待应答
* <span id="ask"> `ask`：发送消息，并阻塞等待应答

如果找不到该端点，这两个方法都会抛出 `IllegalStateException`：

```text
Driver endpoint is not known.
```

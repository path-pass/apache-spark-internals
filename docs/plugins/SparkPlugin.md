---
tags:
  - DeveloperApi
---

# SparkPlugin { #sparkplugin }

`SparkPlugin` 是对 Spark 应用程序自定义扩展的[抽象](#contract)。

## 契约 { #contract }

### <span id="driverPlugin"> Driver 端组件 { #driver-side-component }

```java
DriverPlugin driverPlugin()
```

以下情况会使用：

* [创建](DriverPluginContainer.md#driverPlugins) `DriverPluginContainer` 时

### <span id="executorPlugin"> Executor 端组件 { #executor-side-component }

```java
ExecutorPlugin executorPlugin()
```

以下情况会使用：

* [创建](ExecutorPluginContainer.md#executorPlugins) `ExecutorPluginContainer` 时

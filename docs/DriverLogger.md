# DriverLogger { #driverlogger }

`DriverLogger`（在 `client` 部署模式下）运行在 driver 上，定期把 driver 日志复制到 Hadoop DFS。

## 创建实例 { #creating-instance }

创建 `DriverLogger` 需要以下参数：

* <span id="conf"> [SparkConf](SparkConf.md)

`DriverLogger` 通过工具方法 [apply](#apply) 创建。

## <span id="apply"> 创建 DriverLogger { #creating-driverlogger }

```scala
apply(
  conf: SparkConf): Option[DriverLogger]
```

满足以下条件时，`apply` 会创建一个 [DriverLogger](#creating-instance)：

1. 启用了配置属性 [spark.driver.log.persistToDfs.enabled](configuration-properties.md#spark.driver.log.persistToDfs.enabled)
1. Spark 应用程序以 `client` 部署模式运行（即 [spark.submit.deployMode](configuration-properties.md#spark.submit.deployMode) 为 `client`）
1. 指定了 [spark.driver.log.dfsDir](configuration-properties.md#spark.driver.log.dfsDir)

如果没有指定 [spark.driver.log.dfsDir](configuration-properties.md#spark.driver.log.dfsDir)，`apply` 会记录如下 WARN 日志：

```text
Driver logs are not persisted because spark.driver.log.dfsDir is not configured
```

以下情况会使用 `apply`：

* [创建](SparkContext.md#_driverLogger) `SparkContext` 时

## <span id="startSync"> 启动 DfsAsyncWriter { #starting-dfsasyncwriter }

```scala
startSync(
  hadoopConf: Configuration): Unit
```

`startSync` 用配置属性 [spark.app.id](configuration-properties.md#spark.app.id) 创建并启动一个 `DfsAsyncWriter`。

以下情况会使用 `startSync`：

* 调用 `SparkContext` 的 [postApplicationStart](SparkContext.md#postApplicationStart) 时

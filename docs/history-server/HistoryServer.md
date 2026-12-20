# HistoryServer { #historyserver }

`HistoryServer` 是 [web UI](../webui/WebUI.md) 的扩展，用于查看正在运行（活动）和已完成的 Spark 应用程序的事件日志。前提是这些应用程序已启用事件日志收集（由配置属性 [spark.eventLog.enabled](configuration-properties.md#spark.eventLog.enabled) 控制）。

## <span id="main"> 启动独立应用程序 HistoryServer { #starting-historyserver-standalone-application }

```scala
main(
  argStrings: Array[String]): Unit
```

`main` 用给定的参数 `argStrings` 创建一个 [HistoryServerArguments](HistoryServerArguments.md)。

`main` 初始化安全设置。

`main` 根据配置属性 [spark.history.provider](configuration-properties.md#spark.history.provider) 创建一个 [ApplicationHistoryProvider](ApplicationHistoryProvider.md)。

`main` 用该 `ApplicationHistoryProvider` 和配置属性 [spark.history.ui.port](configuration-properties.md#spark.history.ui.port) 创建一个 [HistoryServer](HistoryServer.md)，并调用它的 [bind](HistoryServer.md#bind)。

`main` 调用该 `ApplicationHistoryProvider` 的 [start](ApplicationHistoryProvider.md#start)。

`main` 注册一个关闭钩子，用于调用 `HistoryServer` 的 [stop](HistoryServer.md#stop)。随后，`main` 一直休眠……*直到世界末日*（让守护线程继续运行）。

## 创建实例 { #creating-instance }

创建 `HistoryServer` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="provider"> [ApplicationHistoryProvider](ApplicationHistoryProvider.md)
* <span id="securityManager"> `SecurityManager`
* <span id="port"> 端口号

创建时，`HistoryServer` 会[初始化自身](#initialize)。

启动独立应用程序 [HistoryServer](#main) 时，会创建 `HistoryServer`。

## <span id="ApplicationCacheOperations"> ApplicationCacheOperations { #applicationcacheoperations }

`HistoryServer` 是一种 [ApplicationCacheOperations](ApplicationCacheOperations.md)。

## <span id="UIRoot"> UIRoot { #uiroot }

`HistoryServer` 是一种 [UIRoot](../rest/UIRoot.md)。

## <span id="initialize"> 初始化 HistoryServer { #initializing-historyserver }

```scala
initialize(): Unit
```

`initialize` 是 [WebUI](../webui/WebUI.md#initialize) 抽象的一部分。

`initialize`……FIXME

## <span id="attachSparkUI"> 挂载 SparkUI { #attaching-sparkui }

```scala
attachSparkUI(
  appId: String,
  attemptId: Option[String],
  ui: SparkUI,
  completed: Boolean): Unit
```

`attachSparkUI` 是 [ApplicationCacheOperations](ApplicationCacheOperations.md#attachSparkUI) 抽象的一部分。

`attachSparkUI`……FIXME

## <span id="getAppUI"> Spark UI { #spark-ui }

```scala
getAppUI(
  appId: String,
  attemptId: Option[String]): Option[LoadedAppUI]
```

`getAppUI` 是 [ApplicationCacheOperations](ApplicationCacheOperations.md#getAppUI) 抽象的一部分。

`getAppUI` 根据 `appId` 和 `attemptId`，从 [ApplicationHistoryProvider](#provider) 获取 Spark 应用程序的 [Spark UI](ApplicationHistoryProvider.md#getAppUI)。

## 日志 { #logging }

为 `org.apache.spark.deploy.history.HistoryServer` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.deploy.history.HistoryServer=ALL
```

参见[日志](../spark-logging.md)。

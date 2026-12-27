# SparkUI { #sparkui }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`SparkUI` 是 Spark 应用程序的 [WebUI](WebUI.md)。

![Web UI 首页：Jobs 标签页](../images/webui/spark-webui-jobs.png)

## 创建实例 { #creating-instance }

创建 `SparkUI` 需要以下参数：

* <span id="store"> [AppStatusStore](../status/AppStatusStore.md)
* <span id="sc"> [SparkContext](../SparkContext.md)
* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="securityManager"> `SecurityManager`
* <span id="appName"> 应用程序名称
* <span id="basePath"> 基础路径
* <span id="startTime"> 启动时间
* <span id="appSparkVersion"> Spark 版本

创建过程中，`SparkUI` 会[初始化自身](#initialize)。

`SparkUI` 通过工具方法 [create](#create) 创建。

### <span id="getUIPort"> UI 端口 { #ui-port }

```scala
getUIPort(
  conf: SparkConf): Int
```

`getUIPort` 从 [SparkConf](../SparkConf.md) 获取配置属性 [spark.ui.port](configuration-properties.md#spark.ui.port) 的值。

以下情况会使用 `getUIPort`：

* [创建](#creating-instance) `SparkUI` 时

## <span id="create"> 创建 SparkUI { #creating-sparkui }

```scala
create(
  sc: Option[SparkContext],
  store: AppStatusStore,
  conf: SparkConf,
  securityManager: SecurityManager,
  appName: String,
  basePath: String,
  startTime: Long,
  appSparkVersion: String): SparkUI
```

`create` 创建一个新的 `SparkUI`，其中 `appSparkVersion` 为当前 Spark 版本。

以下情况会使用 `create`：

* 在配置属性 [spark.ui.enabled](configuration-properties.md#spark.ui.enabled) 已启用的情况下[创建](../SparkContext-creating-instance-internals.md#_ui) `SparkContext` 时
* 从 `FsHistoryProvider`（Spark 历史服务器）获取 [Spark 应用程序的 Web UI](../history-server/FsHistoryProvider.md#getAppUI) 时

## <span id="initialize"> 初始化 { #initializing }

```scala
initialize(): Unit
```

`initialize` 是 [WebUI](WebUI.md#initialize) 抽象的一部分。

`initialize` 创建并挂载以下标签页：

1. [JobsTab](JobsTab.md)
1. [StagesTab](StagesTab.md)
1. [StorageTab](StorageTab.md)
1. [EnvironmentTab](EnvironmentTab.md)
1. [ExecutorsTab](ExecutorsTab.md)

`initialize` 将当前 SparkUI 实例作为 [UIRoot](#UIRoot) [挂载](../rest/ApiRootResource.md#getServletHandler)。

`initialize` 根据配置属性 [spark.ui.prometheus.enabled](configuration-properties.md#spark.ui.prometheus.enabled)，为 executor 指标[挂载 PrometheusResource](PrometheusResource.md#getServletHandler)。

## <span id="UIRoot"> UIRoot { #uiroot }

`SparkUI` 是一种 [UIRoot](../rest/UIRoot.md)

## 待审校 { #review-me }

以下情况会[创建](#creating-instance) SparkUI：

* 创建 [SparkContext](../SparkContext.md) 时（针对启用了配置属性 [spark.ui.enabled](configuration-properties.md#spark.ui.enabled) 的运行中 Spark 应用程序）

* 从 `FsHistoryProvider` 获取[应用程序 UI](../history-server/FsHistoryProvider.md#getAppUI) 时（针对运行中或已完成的 Spark 应用程序）

**为运行中的 Spark 应用程序创建 SparkUI**

![](../images/webui/spark-webui-SparkUI.png)

为运行中的 Spark 应用程序创建 `SparkContext` 时，也会[创建](#create_1) SparkUI，并向其传入以下参数：

* 用于运行中 Spark 应用程序的 [AppStatusStore](../SparkContext-creating-instance-internals.md#_statusStore)（包含使用 [InMemoryStore](../core/InMemoryStore.md) 的 [ElementTrackingStore](../status/ElementTrackingStore.md)，以及针对运行中 Spark 应用程序的 [AppStatusListener](../status/AppStatusListener.md)）

* Spark 应用程序的名称，即配置属性 [spark.app.name](../SparkConf.md) 的值

* 空的基础路径

启动时，SparkUI 绑定到地址 [appUIAddress](#appUIAddress)，可以用环境变量 `SPARK_PUBLIC_DNS` 或 Spark 属性 [spark.driver.host](../driver.md) 控制该地址。

!!! note

    打开配置属性 [spark.ui.killEnabled](configuration-properties.md#spark.ui.killEnabled) 时，SparkUI [允许杀死作业和阶段](#initialize_1)（受 `SecurityManager.checkModifyPermissions` 权限约束）。

SparkUI 会得到一个 [AppStatusStore](#store_1)，随后用于以下场景：

* [初始化标签页](#initialize_1)，即 [JobsTab](JobsTab.md#creating-instance), [StagesTab](StagesTab.md#creating-instance), [StorageTab](StorageTab.md#creating-instance), [EnvironmentTab](EnvironmentTab.md#creating-instance)

* 从 `AbstractApplicationResource` 获取 [jobsList](../rest/AbstractApplicationResource.md#jobsList), [oneJob](../rest/AbstractApplicationResource.md#oneJob), [executorList](../rest/AbstractApplicationResource.md#executorList), [allExecutorList](../rest/AbstractApplicationResource.md#allExecutorList), [rddList](../rest/AbstractApplicationResource.md#rddList), [rddData](../rest/AbstractApplicationResource.md#rddData), [environmentInfo](../rest/AbstractApplicationResource.md#environmentInfo) 时

* 从 `StagesResource` 获取 [stageList](../rest/StagesResource.md#stageList), [stageData](../rest/StagesResource.md#stageData), [oneAttemptData](../rest/StagesResource.md#oneAttemptData), [taskSummary](../rest/StagesResource.md#taskSummary), [taskList](../rest/StagesResource.md#taskList) 时

* 从 SparkUI 获取当前 Spark 用户时

* 创建 Spark SQL 的 `SQLTab` 时（调用 `SQLHistoryServerPlugin` 的 `setupUI` 时）

* 创建 Spark Streaming 的 `BatchPage` 时

<span id="internal-registries"></span>

**SparkUI 的内部属性（例如注册表、计数器和标志）**

| 名称 | 描述 |
|---|---|
| `appId` | <span id="appId"></span> |

!!! tip

    为 `org.apache.spark.ui.SparkUI` logger 启用 `INFO` 日志级别，即可查看其内部运行情况。

    在 `conf/log4j.properties` 中添加以下内容：

    ```
    log4j.logger.org.apache.spark.ui.SparkUI=INFO
    ```

    参见[日志](../spark-logging.md)。

## 分配 Spark 应用程序的唯一标识符：方法 `setAppId` { #setAppId }

```scala
setAppId(id: String): Unit
```

`setAppId` 设置内部的 [appId](#appId)。

创建 [SparkContext](../SparkContext.md) 时，会使用 `setAppId`。

## 停止 SparkUI：方法 `stop` { #stop }

```scala
stop(): Unit
```

`stop` 停止 HTTP 服务器，并记录如下 INFO 日志：

```
INFO SparkUI: Stopped Spark web UI at [appUIAddress]
```

!!! note

    上面 INFO 日志中的 `appUIAddress` 是方法 [appUIAddress](#appUIAddress) 的结果。

## 方法 `appUIAddress` { #appUIAddress }

```scala
appUIAddress: String
```

`appUIAddress` 返回 Spark 应用程序 Web UI 的完整 URL，包括协议前缀 `http://`。

在内部，`appUIAddress` 使用 [appUIHostPort](#appUIHostPort)。

## 方法 `createLiveUI` { #createLiveUI }

```scala
createLiveUI(
  sc: SparkContext,
  conf: SparkConf,
  listenerBus: SparkListenerBus,
  jobProgressListener: JobProgressListener,
  securityManager: SecurityManager,
  appName: String,
  startTime: Long): SparkUI
```

`createLiveUI` 为运行中的 Spark 应用程序创建一个 SparkUI。

在内部，`createLiveUI` 只是把调用转发给 [create](#create_1)。

创建 [SparkContext](../SparkContext.md) 时，会使用 `createLiveUI`。

## 方法 `createHistoryUI` { #createHistoryUI }

!!! caution

    FIXME

## 方法 `appUIHostPort` { #appUIHostPort }

```scala
appUIHostPort: String
```

`appUIHostPort` 返回 Spark 应用程序 Web UI 的公共主机名和端口，不含协议前缀。

!!! note

    [appUIAddress](#appUIAddress) 使用 `appUIHostPort`，并加上协议前缀 `http://`。

## 方法 `getAppName` { #getAppName }

```scala
getAppName: String
```

`getAppName` 返回（SparkUI 实例的）Spark 应用程序名称。

!!! note

    Spark Streaming 的 REST API（`BaseStreamingAppResource`）找不到流式监听器，需要在错误消息中给出应用程序名称时使用 `getAppName`。

## 创建 SparkUI 实例：工厂方法 `create` { #create_1 }

```scala
create(
  sc: Option[SparkContext],
  store: AppStatusStore,
  conf: SparkConf,
  securityManager: SecurityManager,
  appName: String,
  basePath: String = "",
  startTime: Long,
  appSparkVersion: String = org.apache.spark.SPARK_VERSION): SparkUI
```

`create` 创建一个以 [AppStatusStore](../status/AppStatusStore.md) 为后端的 SparkUI。

在内部，`create` 只是（用预定义的 Spark 版本）创建一个新的 [SparkUI](#creating-instance)。

以下情况会使用 `create`：

* 创建 [SparkContext](../SparkContext.md) 时
* 调用 `FsHistoryProvider` 的 [getAppUI](../history-server/FsHistoryProvider.md#getAppUI) 时（针对已经结束的 Spark 应用程序）

## 创建实例 { #creating-instance_1 }

创建 SparkUI 需要以下参数：

* <span id="store_1"></span> [AppStatusStore](../status/AppStatusStore.md)
* <span id="sc_1"></span> [SparkContext](../SparkContext.md)
* <span id="conf_1"></span> [SparkConf](../SparkConf.md)
* <span id="securityManager_1"></span> `SecurityManager`
* <span id="appName_1"></span> 应用程序名称
* <span id="basePath_1"></span> `basePath`
* <span id="startTime_1"></span> 启动时间
* <span id="appSparkVersion_1"></span> `appSparkVersion`

SparkUI 会初始化[内部注册表和计数器](#internal-registries)以及[标签页和处理器](#initialize_1)。

## 挂载标签页和上下文处理器：方法 `initialize` { #initialize_1 }

```scala
initialize(): Unit
```

!!! note

    `initialize` 是 [WebUI 契约](WebUI.md#initialize)的一部分，用于初始化 Web 组件。

`initialize` 创建并挂载以下标签页，创建时传入对 SparkUI 及其 [AppStatusStore](#store_1) 的引用：

1. [StagesTab](StagesTab.md)
1. [StorageTab](StorageTab.md)
1. [EnvironmentTab](EnvironmentTab.md)
1. [ExecutorsTab](ExecutorsTab.md)

最后，`initialize` 创建并[挂载](WebUI.md)以下 `ServletContextHandlers`：

1. [创建一个静态处理器](JettyUtils.md#createStaticHandler)，用于提供静态目录中的文件，即通过 `/static` 提供（CLASSPATH 上）目录 `org/apache/spark/ui/static` 中的静态文件

1. 为 [Status REST API](../rest/index.md) [创建上下文处理器 /api/*](../rest/ApiRootResource.md#getServletHandler)

1. [创建一个重定向处理器](JettyUtils.md#createRedirectHandler)，把 `/jobs/job/kill` 重定向到 `/jobs/`，并在重定向之前调用 `JobsTab` 的 [handleKillRequest](JobsTab.md)

1. [创建一个重定向处理器](JettyUtils.md#createRedirectHandler)，把 `/stages/stage/kill` 重定向到 `/stages/`，并在重定向之前调用 `StagesTab` 的 [handleKillRequest](StagesTab.md)

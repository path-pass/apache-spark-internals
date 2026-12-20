# SparkUI { #sparkui }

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

以下情况会<<creating-instance, 创建>> SparkUI：

* 创建 [SparkContext](../SparkContext.md) 时（针对启用了配置属性 spark-webui-properties.md#spark.ui.enabled[spark.ui.enabled] 的运行中 Spark 应用程序）

* 从 `FsHistoryProvider` 获取 spark-history-server:FsHistoryProvider.md#getAppUI[应用程序 UI] 时（针对运行中或已完成的 Spark 应用程序）

.为运行中的 Spark 应用程序创建 SparkUI
image::spark-webui-SparkUI.png[align="center"]

为运行中的 Spark 应用程序创建 `SparkContext` 时，也会<<create, 创建>> SparkUI，并向其传入以下参数：

* 用于运行中 Spark 应用程序的 [AppStatusStore](../SparkContext-creating-instance-internals.md#_statusStore)（包含使用 core:InMemoryStore.md[] 的 [ElementTrackingStore](../status/ElementTrackingStore.md)，以及针对运行中 Spark 应用程序的 [AppStatusListener](../status/AppStatusListener.md)）

* Spark 应用程序的名称，即配置属性 SparkConf.md#spark.app.name[spark.app.name] 的值

* 空的基础路径

启动时，SparkUI 绑定到地址 <<appUIAddress, appUIAddress>>，可以用环境变量 `SPARK_PUBLIC_DNS` 或 Spark 属性 spark-driver.md#spark_driver_host[spark.driver.host] 控制该地址。

NOTE: 打开配置属性 spark-webui-properties.md#spark.ui.killEnabled[spark.ui.killEnabled] 时，SparkUI <<initialize, 允许杀死作业和阶段>>（受 `SecurityManager.checkModifyPermissions` 权限约束）。

SparkUI 会得到一个 <<store, AppStatusStore>>，随后用于以下场景：

* <<initialize, 初始化标签页>>，即 JobsTab.md#creating-instance[JobsTab], spark-webui-StagesTab.md#creating-instance[StagesTab], spark-webui-StorageTab.md#creating-instance[StorageTab], spark-webui-EnvironmentTab.md#creating-instance[EnvironmentTab]

* 从 `AbstractApplicationResource` 获取 spark-api-AbstractApplicationResource.md#jobsList[jobsList], spark-api-AbstractApplicationResource.md#oneJob[oneJob], spark-api-AbstractApplicationResource.md#executorList[executorList], spark-api-AbstractApplicationResource.md#allExecutorList[allExecutorList], spark-api-AbstractApplicationResource.md#rddList[rddList], spark-api-AbstractApplicationResource.md#rddData[rddData], spark-api-AbstractApplicationResource.md#environmentInfo[environmentInfo] 时

* 从 `StagesResource` 获取 spark-api-StagesResource.md#stageList[stageList], spark-api-StagesResource.md#stageData[stageData], spark-api-StagesResource.md#oneAttemptData[oneAttemptData], spark-api-StagesResource.md#taskSummary[taskSummary], spark-api-StagesResource.md#taskList[taskList] 时

* 从 SparkUI 获取当前 <<getSparkUser, Spark 用户>>时

* 创建 Spark SQL 的 `SQLTab` 时（调用 `SQLHistoryServerPlugin` 的 `setupUI` 时）

* 创建 Spark Streaming 的 `BatchPage` 时

[[internal-registries]]
.SparkUI 的内部属性（例如注册表、计数器和标志）
[cols="1,2",options="header",width="100%"]
|===
| 名称
| 描述

| `appId`
| [[appId]]
|===

[TIP]
====
为 `org.apache.spark.ui.SparkUI` logger 启用 `INFO` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```
log4j.logger.org.apache.spark.ui.SparkUI=INFO
```

参见 spark-logging.md[日志]。 { #refer-to-spark-loggingmdlogging }
====

== [[setAppId]] 分配 Spark 应用程序的唯一标识符：方法 `setAppId`

[source, scala]
----
setAppId(id: String): Unit
----

`setAppId` 设置内部的 <<appId, appId>>。

创建 [SparkContext](../SparkContext.md) 时，会使用 `setAppId`。

== [[stop]] 停止 SparkUI：方法 `stop`

[source, scala]
----
stop(): Unit
----

`stop` 停止 HTTP 服务器，并记录如下 INFO 日志：

```
INFO SparkUI: Stopped Spark web UI at [appUIAddress]
```

NOTE: 上面 INFO 日志中的 `appUIAddress` 是方法 <<appUIAddress, appUIAddress>> 的结果。

== [[appUIAddress]] 方法 `appUIAddress`

[source, scala]
----
appUIAddress: String
----

`appUIAddress` 返回 Spark 应用程序 Web UI 的完整 URL，包括协议前缀 `http://`。

在内部，`appUIAddress` 使用 <<appUIHostPort, appUIHostPort>>。

== [[createLiveUI]] 方法 `createLiveUI`

[source, scala]
----
createLiveUI(
  sc: SparkContext,
  conf: SparkConf,
  listenerBus: SparkListenerBus,
  jobProgressListener: JobProgressListener,
  securityManager: SecurityManager,
  appName: String,
  startTime: Long): SparkUI
----

`createLiveUI` 为运行中的 Spark 应用程序创建一个 SparkUI。

在内部，`createLiveUI` 只是把调用转发给 <<create, create>>。

创建 [SparkContext](../SparkContext.md) 时，会使用 `createLiveUI`。

== [[createHistoryUI]] 方法 `createHistoryUI`

CAUTION: FIXME

== [[appUIHostPort]] 方法 `appUIHostPort`

[source, scala]
----
appUIHostPort: String
----

`appUIHostPort` 返回 Spark 应用程序 Web UI 的公共主机名和端口，不含协议前缀。

NOTE: <<appUIAddress, appUIAddress>> 使用 `appUIHostPort`，并加上协议前缀 `http://`。

== [[getAppName]] 方法 `getAppName`

[source, scala]
----
getAppName: String
----

`getAppName` 返回（SparkUI 实例的）Spark 应用程序名称。

NOTE: 以下情况会使用 `getAppName`：……FIXME

== [[create]] 创建 SparkUI 实例：工厂方法 `create`

[source, scala]
----
create(
  sc: Option[SparkContext],
  store: AppStatusStore,
  conf: SparkConf,
  securityManager: SecurityManager,
  appName: String,
  basePath: String = "",
  startTime: Long,
  appSparkVersion: String = org.apache.spark.SPARK_VERSION): SparkUI
----

`create` 创建一个以 core:AppStatusStore.md[] 为后端的 SparkUI。

在内部，`create` 只是（用预定义的 Spark 版本）创建一个新的 <<creating-instance, SparkUI>>。

以下情况会使用 `create`：

* 创建 [SparkContext](../SparkContext.md) 时
* 调用 `FsHistoryProvider` 的 spark-history-server:FsHistoryProvider.md#getAppUI[getAppUI] 时（针对已经结束的 Spark 应用程序）

## 创建实例 { #creating-instance_1 }

创建 SparkUI 需要以下参数：

* [[store]] core:AppStatusStore.md[]
* [[sc]] SparkContext.md[]
* [[conf]] SparkConf.md[SparkConf]
* [[securityManager]] `SecurityManager`
* [[appName]] 应用程序名称
* [[basePath]] `basePath`
* [[startTime]] 启动时间
* [[appSparkVersion]] `appSparkVersion`

SparkUI 会初始化<<internal-registries, 内部注册表和计数器>>以及<<initialize, 标签页和处理器>>。

== [[initialize]] 挂载标签页和上下文处理器：方法 `initialize`

[source, scala]
----
initialize(): Unit
----

NOTE: `initialize` 是 spark-webui-WebUI.md#initialize[WebUI 契约]的一部分，用于初始化 Web 组件。

`initialize` 创建并<<attachTab, 挂载>>以下标签页，创建时传入对 SparkUI 及其 <<store, AppStatusStore>> 的引用：

. spark-webui-StagesTab.md[StagesTab]
. spark-webui-StorageTab.md[StorageTab]
. spark-webui-EnvironmentTab.md[EnvironmentTab]
. spark-webui-ExecutorsTab.md[ExecutorsTab]

最后，`initialize` 创建并 spark-webui-WebUI.md#attachHandler[挂载]以下 `ServletContextHandlers`：

. spark-webui-JettyUtils.md#createStaticHandler[创建一个静态处理器]，用于提供静态目录中的文件，即通过 `/static` 提供（CLASSPATH 上）目录 `org/apache/spark/ui/static` 中的静态文件

. 为 spark-api.md[Status REST API] spark-api-ApiRootResource.md#getServletHandler[创建上下文处理器 /api/*]

. spark-webui-JettyUtils.md#createRedirectHandler[创建一个重定向处理器]，把 `/jobs/job/kill` 重定向到 `/jobs/`，并在重定向之前调用 `JobsTab` 的 [handleKillRequest](JobsTab.md#handleKillRequest)

. spark-webui-JettyUtils.md#createRedirectHandler[创建一个重定向处理器]，把 `/stages/stage/kill` 重定向到 `/stages/`，并在重定向之前调用 `StagesTab` 的 spark-webui-StagesTab.md#handleKillRequest[handleKillRequest]

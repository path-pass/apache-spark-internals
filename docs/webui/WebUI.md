# WebUI { #webui }

`WebUI` 是 [UI](#implementations) 的[抽象](#contract)。

## 契约 { #contract }

### <span id="initialize"> 初始化 { #initializing }

```scala
initialize(): Unit
```

初始化 UI 的组件

由各[实现](#implementations)自己使用。

!!! NOTE
    `initialize` 并没有给 Scala 类型层次结构带来什么特别的东西，只是提供一个在各 [WebUI](#implementations) 中通用的名称。
    换句话说，`initialize` 不参与任何设计模式或类型层次结构，作为契约的一部分并没有实际作用。

## 实现 { #implementations }

* [HistoryServer](../history-server/HistoryServer.md)
* MasterWebUI (Spark Standalone)
* MesosClusterUI (Spark on Mesos)
* [SparkUI](SparkUI.md)
* WorkerWebUI (Spark Standalone)

## 创建实例 { #creating-instance }

创建 `WebUI` 需要以下参数：

* <span id="securityManager"> `SecurityManager`
* <span id="sslOptions"> `SSLOptions`
* <span id="port"> 端口
* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="basePath"> 基础路径（默认值：空）
* <span id="name"> 名称（默认值：空）

??? note "抽象类"
    `WebUI` 是一个抽象类，不能直接创建。创建[具体的 WebUI 实现](#implementations)时，会间接创建它。

## <span id="tabs"><span id="getTabs"> 标签页 { #tabs }

`WebUI` 用注册表 `tabs` 记录（已[挂载](#attachTab)的）[WebUITab](WebUITab.md)。

标签页可以[挂载](#attachTab)和[卸载](#detachTab)。

### <span id="attachTab"> 挂载标签页 { #attaching-tab }

```scala
attachTab(
  tab: WebUITab): Unit
```

`attachTab` [挂载](#attachPage)给定 [WebUITab](WebUITab.md) 的所有[页面](WebUITab.md#pages)，并将该标签页加入注册表 [tabs](#tabs)。

### <span id="detachTab"> 卸载标签页 { #detaching-tab }

```scala
detachTab(
  tab: WebUITab): Unit
```

`detachTab` [卸载](#detachPage)给定 [WebUITab](WebUITab.md) 的所有[页面](WebUITab.md#pages)，并将该标签页从注册表 [tabs](#tabs) 中移除。

## <span id="pageToHandlers"> 页面 { #pages }

`WebUI` 用注册表 `pageToHandlers` 记录 [WebUIPage](WebUIPage.md) 及其关联的 `ServletContextHandler`。

页面可以[挂载](#attachPage)和[卸载](#detachPage)。

### <span id="attachPage"> 挂载页面 { #attaching-page }

```scala
attachPage(
  page: WebUIPage): Unit
```

`attachPage`……FIXME

以下情况会使用 `attachPage`：

* 请求 `WebUI` [挂载标签页](#attachTab)时
* *其他*

### <span id="detachPage"> 卸载页面 { #detaching-page }

```scala
detachPage(
  page: WebUIPage): Unit
```

`detachPage` 把给定的 [WebUIPage](WebUIPage.md) 连同其所有处理器一起从 UI（注册表 [pageToHandlers](#pageToHandlers)）中移除。

以下情况会使用 `detachPage`：

* 请求 `WebUI` [卸载标签页](#detachTab)时

## 日志 { #logging }

`WebUI` 是抽象类，日志通过其[实现](#implementations)的 logger 配置。

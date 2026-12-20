# WebUIPage { #webuipage }

`WebUIPage` 是对 [WebUI](WebUI.md) 中[页面](#implementations)的[抽象](#contract)，这些页面可以渲染为 [HTML](#render) 和 [JSON](#renderJson)。

## 契约 { #contract }

### <span id="render"> 把页面渲染为 HTML { #rendering-page-to-html }

```scala
render(
  request: HttpServletRequest): Seq[Node]
```

以下情况会使用：

* 请求 `WebUI` [挂载页面](WebUI.md#attachPage)（以处理该 [URL](#prefix)）时

## 实现 { #implementations }

* AllExecutionsPage
* [AllJobsPage](AllJobsPage.md)
* [AllStagesPage](AllStagesPage.md)
* ApplicationPage
* BatchPage
* DriverPage
* [EnvironmentPage](EnvironmentPage.md)
* ExecutionPage
* [ExecutorsPage](ExecutorsPage.md)
* [ExecutorThreadDumpPage](ExecutorThreadDumpPage.md)
* HistoryPage
* [JobPage](JobPage.md)
* LogPage
* MasterPage
* MesosClusterPage
* [PoolPage](PoolPage.md)
* [RDDPage](RDDPage.md)
* [StagePage](StagePage.md)
* [StoragePage](StoragePage.md)
* StreamingPage
* StreamingQueryPage
* StreamingQueryStatisticsPage
* ThriftServerPage
* ThriftServerSessionPage
* WorkerPage

## 创建实例 { #creating-instance }

创建 `WebUIPage` 需要以下参数：

* <span id="prefix"> URL 前缀

??? note "抽象类"
    `WebUIPage` 是一个抽象类，不能直接创建。创建[具体的 WebUIPage 实现](#implementations)时，会间接创建它。

## <span id="renderJson"> 把页面渲染为 JSON { #rendering-page-to-json }

```scala
renderJson(
  request: HttpServletRequest): JValue
```

`renderJson` 默认返回 `JNothing`。

以下情况会使用 `renderJson`：

* 请求 `WebUI` [挂载页面](WebUI.md#attachPage)（并处理 URL `/json`）时

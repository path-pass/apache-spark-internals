# UIUtils { #UIUtils }

!!! note "中文版补充"

    本页中英文原版标为 FIXME 的内容，由中文版根据 Spark 4.2.0 源码补写；`headerSparkPage` 的签名也已按该版本更新。

`UIUtils` 是一个工具对象，提供生成 Web UI 页面的公共方法，例如页面框架、表格、进度条、提示信息和有向无环图（DAG）可视化，以及日期、时长和数字的格式化。

## 方法 `headerSparkPage` { #headerSparkPage }

```scala
headerSparkPage(
  request: HttpServletRequest,
  title: String,
  content: => Seq[Node],
  activeTab: SparkUITab,
  helpText: Option[String] = None,
  showVisualization: Boolean = false,
  useDataTables: Boolean = false,
  useTimeline: Boolean = false): Seq[Node]
```

`headerSparkPage` 生成一个完整的 HTML 页面，包括：

* 公共的样式表和脚本
* 导航栏，其中列出所有标签页，并突出显示 `activeTab`
* 标题 `title`，以及 `helpText` 对应的提示信息（如果有）
* 页面内容 `content`
* 页脚

以下标志决定是否加载额外的脚本：

* `showVisualization`：有向无环图可视化
* `useDataTables`：DataTables 表格
* `useTimeline`：时间线

!!! note

    Spark 应用程序 Web UI 的多个页面在渲染时使用 `headerSparkPage`，例如 [AllJobsPage](AllJobsPage.md)、[JobPage](JobPage.md)、[AllStagesPage](AllStagesPage.md)、[StagePage](StagePage.md)、[StoragePage](StoragePage.md) 和 [EnvironmentPage](EnvironmentPage.md)。

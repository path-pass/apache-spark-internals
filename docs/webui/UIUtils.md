== [[UIUtils]] UIUtils

`UIUtils` 是一个工具对象，用于……FIXME

=== [[headerSparkPage]] 方法 `headerSparkPage`

[source, scala]
----
headerSparkPage(
  request: HttpServletRequest,
  title: String,
  content: => Seq[Node],
  activeTab: SparkUITab,
  refreshInterval: Option[Int] = None,
  helpText: Option[String] = None,
  showVisualization: Boolean = false,
  useDataTables: Boolean = false): Seq[Node]
----

`headerSparkPage`……FIXME

NOTE: 以下情况会使用 `headerSparkPage`：……FIXME

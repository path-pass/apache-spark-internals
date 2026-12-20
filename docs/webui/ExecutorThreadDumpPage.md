# ExecutorThreadDumpPage { #executorthreaddumppage }

## 待审校 { #review-me }

<span id="prefix"></span>
`ExecutorThreadDumpPage` 是一种 [WebUIPage](WebUIPage.md)，其[前缀](WebUIPage.md#prefix)为 *threadDump*。

[创建](ExecutorsTab.md#creating-instance) `ExecutorsTab` 时，只有启用了配置属性 `spark.ui.threadDumpsEnabled`，才会[创建](#creating-instance) `ExecutorThreadDumpPage`。

!!! note

    配置属性 `spark.ui.threadDumpsEnabled` 默认启用（即 `true`）。

### 创建 ExecutorThreadDumpPage 实例 { #creating-instance }

创建 `ExecutorThreadDumpPage` 需要以下参数：

* <span id="parent"></span> [SparkUITab](SparkUITab.md)
* <span id="sc"></span> 可选的 [SparkContext](../SparkContext.md)

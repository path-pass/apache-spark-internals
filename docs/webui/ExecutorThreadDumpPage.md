# ExecutorThreadDumpPage { #executorthreaddumppage }

## 待审校 { #review-me }

[[prefix]]
`ExecutorThreadDumpPage` 是一种 spark-webui-WebUIPage.md[WebUIPage]，其 spark-webui-WebUIPage.md#prefix[前缀]为 *threadDump*。

spark-webui-ExecutorsTab.md#creating-instance[创建] `ExecutorsTab` 时，只有启用了配置属性 `spark.ui.threadDumpsEnabled`，才会<<creating-instance, 创建>> `ExecutorThreadDumpPage`。

NOTE: 配置属性 `spark.ui.threadDumpsEnabled` 默认启用（即 `true`）。

=== [[creating-instance]] 创建 ExecutorThreadDumpPage 实例

创建 `ExecutorThreadDumpPage` 需要以下参数：

* [[parent]] spark-webui-SparkUITab.md[SparkUITab]
* [[sc]] 可选的 SparkContext.md[]

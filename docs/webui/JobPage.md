# JobPage { #jobpage }

## 待审校 { #review-me }

[[prefix]]
`JobPage` 是一种 spark-webui-WebUIPage.md[WebUIPage]，其 spark-webui-WebUIPage.md#prefix[前缀]为 *job*。

只有在[创建](JobsTab.md#creating-instance) `JobsTab` 时，才会<<creating-instance, 创建>> `JobPage`。

=== [[creating-instance]] 创建 JobPage 实例

创建 `JobPage` 需要以下参数：

* [[parent]] 父 [JobsTab](JobsTab.md)
* [[store]] core:AppStatusStore.md[]

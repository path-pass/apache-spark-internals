== [[RDDPage]] RDDPage

[[prefix]]
`RDDPage` 是一种 spark-webui-WebUIPage.md[WebUIPage]，其 spark-webui-WebUIPage.md#prefix[前缀]为 *rdd*。

只有在 spark-webui-StorageTab.md#creating-instance[创建] `StorageTab` 时，才会<<creating-instance, 创建>> `RDDPage`。

[[creating-instance]]
创建 `RDDPage` 需要以下参数：

* [[parent]] 父 spark-webui-SparkUITab.md[SparkUITab]
* [[store]] core:AppStatusStore.md[]

=== [[render]] 方法 `render`

[source, scala]
----
render(request: HttpServletRequest): Seq[Node]
----

NOTE: `render` 是 spark-webui-WebUIPage.md#render[WebUIPage 契约]的一部分，用于……FIXME。

`render`……FIXME

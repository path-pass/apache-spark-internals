# EnvironmentPage { #environmentpage }

## 待审校 { #review-me }

[[prefix]]
`EnvironmentPage` 是一种 spark-webui-WebUIPage.md[WebUIPage]，其 spark-webui-WebUIPage.md#prefix[前缀]为空。

只有在 spark-webui-EnvironmentTab.md#creating-instance[创建] `EnvironmentTab` 时，才会<<creating-instance, 创建>> `EnvironmentPage`。

== [[creating-instance]] 创建 EnvironmentPage 实例

创建 `EnvironmentPage` 需要以下参数：

* [[parent]] 父 spark-webui-EnvironmentTab.md[EnvironmentTab]
* [[conf]] SparkConf.md[SparkConf]
* [[store]] core:AppStatusStore.md[]

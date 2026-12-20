# EnvironmentTab { #environmenttab }

![Web UI 中的 Environment 标签页](../images/webui/spark-webui-environment.png)

## 待审校 { #review-me }

[[prefix]]
`EnvironmentTab` 是一种 spark-webui-SparkUITab.md[SparkUITab]，其 spark-webui-SparkUITab.md#prefix[前缀]为 *environment*。

只有在 `SparkUI` spark-webui-SparkUI.md#initialize[初始化]时，才会<<creating-instance, 创建>> `EnvironmentTab`。

[[creating-instance]]
创建 `EnvironmentTab` 需要以下参数：

* [[parent]] 父 spark-webui-SparkUI.md[SparkUI]
* [[store]] core:AppStatusStore.md[]

创建时，`EnvironmentTab` 会创建页面 spark-webui-EnvironmentPage.md#creating-instance[EnvironmentPage]，并立即 spark-webui-WebUITab.md#attachPage[挂载]它。

# EnvironmentTab { #environmenttab }

![Web UI 中的 Environment 标签页](../images/webui/spark-webui-environment.png)

## 待审校 { #review-me }

<span id="prefix"></span>
`EnvironmentTab` 是一种 [SparkUITab](SparkUITab.md)，其[前缀](SparkUITab.md#prefix)为 *environment*。

只有在 `SparkUI` [初始化](SparkUI.md#initialize)时，才会[创建](#creating-instance) `EnvironmentTab`。

<span id="creating-instance"></span>
创建 `EnvironmentTab` 需要以下参数：

* <span id="parent"></span> 父 [SparkUI](SparkUI.md)
* <span id="store"></span> [AppStatusStore](../status/AppStatusStore.md)

创建时，`EnvironmentTab` 会创建页面 [EnvironmentPage](EnvironmentPage.md#creating-instance)，并立即[挂载](WebUITab.md#attachPage)它。

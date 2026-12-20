# ExecutorsTab { #executorstab }

![Web UI 中的 Executors 标签页（本地模式）](../images/webui/spark-webui-executors.png)

## 待审校 { #review-me }

<span id="prefix"></span>
`ExecutorsTab` 是一种 [SparkUITab](SparkUITab.md)，其[前缀](SparkUITab.md#prefix)为 *executors*。

只有在 `SparkUI` [初始化](SparkUI.md#initialize)时，才会[创建](#creating-instance) `ExecutorsTab`。

<span id="creating-instance"></span>

<span id="parent"></span>
创建 `ExecutorsTab` 时需要传入父 [SparkUI](SparkUI.md)。

[创建](#creating-instance)时，`ExecutorsTab` 会创建以下页面，并立即[挂载](WebUITab.md#attachPage)它们：

* [ExecutorsPage](ExecutorsPage.md)

* [ExecutorThreadDumpPage](ExecutorThreadDumpPage.md)

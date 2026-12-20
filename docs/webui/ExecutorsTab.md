# ExecutorsTab { #executorstab }

![Web UI 中的 Executors 标签页（本地模式）](../images/webui/spark-webui-executors.png)

## 待审校 { #review-me }

[[prefix]]
`ExecutorsTab` 是一种 spark-webui-SparkUITab.md[SparkUITab]，其 spark-webui-SparkUITab.md#prefix[前缀]为 *executors*。

只有在 `SparkUI` spark-webui-SparkUI.md#initialize[初始化]时，才会<<creating-instance, 创建>> `ExecutorsTab`。

[[creating-instance]]
[[parent]]
创建 `ExecutorsTab` 时需要传入父 spark-webui-SparkUI.md[SparkUI]。

<<creating-instance, 创建>>时，`ExecutorsTab` 会创建以下页面，并立即 spark-webui-WebUITab.md#attachPage[挂载]它们：

* spark-webui-ExecutorsPage.md[ExecutorsPage]

* spark-webui-ExecutorThreadDumpPage.md[ExecutorThreadDumpPage]

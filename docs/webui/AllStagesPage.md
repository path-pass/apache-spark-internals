# AllStagesPage { #allstagespage }

`AllStagesPage` 是 [StagesTab](StagesTab.md) 的一个 [WebUIPage](WebUIPage.md)。

![FAIR 调度模式下 Web UI 中的 Stages 标签页（只有调度池）](../images/webui/spark-webui-stages-alljobs.png)

![FAIR 调度模式下 Web UI 中的 Stages 标签页（有调度池和阶段）](../images/webui/spark-webui-stages.png)

## 创建实例 { #creating-instance }

创建 `AllStagesPage` 需要以下参数：

* <span id="parent"> 父 [StagesTab](StagesTab.md)

## <span id="render"> 渲染页面 { #rendering-page }

```scala
render(
  request: HttpServletRequest): Seq[Node]
```

`render` 是 [WebUIPage](WebUIPage.md#render) 抽象的一部分。

`render` 从[父 StagesTab](#parent) 的 [AppStatusStore](../status/AppStatusStore.md) 获取[阶段](../status/AppStatusStore.md#stageList)和[应用程序摘要](../status/AppStatusStore.md#appSummary)，用这些数据渲染 `Stages for All Jobs` 页面。

## <span id="headers"> 阶段表头 { #stage-headers }

`AllStagesPage` 为 Stages 表格使用以下表头和提示文字。

表头   | 提示文字
---------|----------
 Stage Id |
 Pool Name |
 Description |
 Submitted |
 Duration | 从阶段提交到其所有任务执行完成所经过的时间。
 Tasks: Succeeded/Total |
 Input | 从 Hadoop 或 Spark 存储读取的字节数。
 Output | 写入 Hadoop 的字节数。
 Shuffle Read | 读取的 shuffle 字节总数和记录总数（包括本地读取的数据和从远程 executor 读取的数据）。
 Shuffle Write | 写入磁盘的字节数和记录数，供后续阶段中的 shuffle 读取。
 Failure Reason | 写入磁盘的字节数和记录数，供后续阶段中的 shuffle 读取。

# AllJobsPage { #alljobspage }

`AllJobsPage` 是 [JobsTab](JobsTab.md) 的一个 [WebUIPage](WebUIPage.md)。

## 创建实例 { #creating-instance }

创建 `AllJobsPage` 需要以下参数：

* <span id="parent"> 父 [JobsTab](JobsTab.md)
* <span id="store"> [AppStatusStore](../status/AppStatusStore.md)

## <span id="render"> 渲染页面 { #rendering-page }

```scala
render(
  request: HttpServletRequest): Seq[Node]
```

`render` 是 [WebUIPage](WebUIPage.md#render) 抽象的一部分。

`render` 从 [AppStatusStore](#store) 获取[作业](../status/AppStatusStore.md#jobsList)、[executor](../status/AppStatusStore.md#executorList)、[applicationInfo](../status/AppStatusStore.md#applicationInfo) 和 [appSummary](../status/AppStatusStore.md#appSummary)，用这些数据渲染 `Spark Jobs` 页面。

## 简介 { #introduction }

`AllJobsPage` 渲染 Spark 应用程序的摘要、事件时间线，以及活跃、已完成和失败的作业。

`AllJobsPage` 显示 **Summary** 部分，包含当前 Spark 用户、总运行时间、调度模式以及各状态的作业数。

![Jobs 标签页中的 Summary 部分](../images/webui/spark-webui-jobs-summary-section.png)

Summary 部分下面是 **Event Timeline** 部分。

![Jobs 标签页中的 Event Timeline](../images/webui/spark-webui-jobs-event-timeline.png)

接下来是 **Active Jobs**、**Completed Jobs** 和 **Failed Jobs** 部分。

![Jobs 标签页中的作业状态部分](../images/webui/spark-webui-jobs-status-section.png)

点击某个作业，即可查看该作业中各个任务所属阶段的信息。

把鼠标悬停在 Event Timeline 中的某个作业上时，不仅会看到作业图例，Summary 部分中的该作业也会高亮显示。

![在 Event Timeline 中悬停在作业上，会在状态部分高亮显示该作业](../images/webui/spark-webui-jobs-timeline-popup.png)

Event Timeline 部分不仅显示作业，还显示 executor。

![Event Timeline 中的 executor](../images/webui/spark-webui-jobs-timeline-executors.png)

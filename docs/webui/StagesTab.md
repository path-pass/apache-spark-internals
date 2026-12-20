# StagesTab { #stagestab }

`StagesTab` 是一种 [SparkUITab](SparkUITab.md)，其 [URL 前缀](SparkUITab.md#prefix)为 `stages`。

![Web UI 中的 Stages 标签页](../images/webui/spark-webui-stages.png)

## 创建实例 { #creating-instance }

创建 `StagesTab` 需要以下参数：

* <span id="parent"> 父 [SparkUI](SparkUI.md)
* <span id="store"> [AppStatusStore](../status/AppStatusStore.md)

以下情况会创建 `StagesTab`：

* 调用 `SparkUI` 的 [initialize](SparkUI.md#initialize) 时

## 页面 { #pages }

[创建](#creating-instance)时，`StagesTab` 会[挂载](WebUITab.md#attachPage)以下页面：

* [AllStagesPage](AllStagesPage.md)
* [StagePage](StagePage.md)（传入 [AppStatusStore](#store)）
* [PoolPage](PoolPage.md)

## 简介 { #introduction }

**Stages** 标签页显示 [Spark 应用程序中所有作业的所有阶段的当前状态](AllStagesPage.md)，还有两个可选页面：[阶段的任务和统计信息](StagePage.md)（选中某个阶段时），以及[调度池详情](PoolPage.md)（应用程序以 [FAIR 调度模式](../scheduler/SchedulingMode.md#FAIR)运行时）。

该标签页的标题是 **Stages for All Jobs**。

尚未提交任何作业（因而没有可显示的阶段）时，页面上只有标题。

![空的 Stages 页面](../images/webui/spark-webui-stages-empty.png)

Stages 页面按状态分组显示 Spark 应用程序中的阶段，分为以下几个部分：

* Active Stages
* Pending Stages
* Completed Stages
* Failed Stages

![有一个阶段已完成的 Stages 页面](../images/webui/spark-webui-stages-completed.png)

只有存在处于某一状态的阶段时，才会显示该状态对应的部分。

在 [FAIR 调度模式](../scheduler/SchedulingMode.md#FAIR)下，可以看到显示调度池的表格。

![Fair Scheduler Pools 表格](../images/webui/spark-webui-stages-fairschedulerpools.png)

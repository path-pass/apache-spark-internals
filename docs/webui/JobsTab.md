# JobsTab { #jobstab }

`JobsTab` 是一种 [SparkUITab](SparkUITab.md)，其 [URL 前缀](SparkUITab.md#prefix)为 `jobs`。

![Web UI 中的 Jobs 标签页](../images/webui/spark-webui-jobs.png)

## 创建实例 { #creating-instance }

创建 `JobsTab` 需要以下参数：

* <span id="parent"> 父 [SparkUI](SparkUI.md)
* <span id="store"> [AppStatusStore](../status/AppStatusStore.md)

以下情况会创建 `JobsTab`：

* 调用 `SparkUI` 的 [initialize](SparkUI.md#initialize) 时

## 页面 { #pages }

[创建](#creating-instance)时，`JobsTab` 会[挂载](WebUITab.md#attachPage)以下页面，并在创建这些页面时传入对 `JobsTab` 自身和 [AppStatusStore](#store) 的引用：

* [AllJobsPage](AllJobsPage.md)
* [JobPage](JobPage.md)

## Event Timeline { #event-timeline }

![Jobs 标签页中的 Event Timeline](../images/webui/spark-webui-jobs-event-timeline.png)

## Details for Job { #details-for-job }

在 [AllJobsPage](AllJobsPage.md) 中点击某个作业，会进入 **Details for Job** 页面。

![Details for Job 页面](../images/webui/spark-webui-jobs-details-for-job.png)

找不到作业 ID 时，会出现消息“No information to display for job ID”。

![Details for Job 页面中的“No information to display for job”](../images/webui/spark-webui-jobs-details-for-job-no-job.png)

![包含活跃阶段和待处理阶段的 Details for Job 页面](../images/webui/spark-webui-jobs-details-for-job-active-pending-stages.png)

![包含四个阶段的 Details for Job 页面](../images/webui/spark-webui-jobs-details-for-job-four-stages.png)

# PoolPage { #poolpage }

`PoolPage` 是 [StagesTab](StagesTab.md) 的一个 [WebUIPage](WebUIPage.md)。

![调度池 production 的详情页面](../images/webui/spark-webui-pool-details.png)

## 创建实例 { #creating-instance }

创建 `PoolPage` 需要以下参数：

* <span id="parent"> 父 [StagesTab](StagesTab.md)

## <span id="prefix"> URL 前缀 { #url-prefix }

`PoolPage` 使用 [URL 前缀](WebUIPage.md#prefix) `pool`。

## <span id="render"> 渲染页面 { #rendering-page }

```scala
render(
  request: HttpServletRequest): Seq[Node]
```

`render` 是 [WebUIPage](WebUIPage.md#render) 抽象的一部分。

`render` 需要请求参数 `poolname` 和 `attempt`。

`render` 从[父 StagesTab](#parent) 的 [AppStatusStore](../status/AppStatusStore.md) 获取 [PoolData](../status/AppStatusStore.md#pool)，用它渲染 `Fair Scheduler Pool` 页面。

## 简介 { #introduction }

Fair Scheduler Pool Details 页面显示 [Schedulable 调度池](../scheduler/Pool.md)的信息，只有 Spark 应用程序使用 [FAIR](../scheduler/SchedulingMode.md#FAIR) 调度模式时才可用。

### Summary 表格 { #summary-table }

**Summary** 表格显示 [Schedulable](../scheduler/Schedulable.md) 调度池的详细信息。

![调度池 production 的 Summary](../images/webui/spark-webui-pool-summary.png)

它包含以下列：

* Pool Name
* Minimum Share
* Pool Weight
* Active Stages（`Schedulable` 调度池中活跃阶段的数量）
* Running Tasks
* SchedulingMode

### Active Stages 表格 { #active-stages-table }

**Active Stages** 表格显示调度池中的活跃阶段。

![调度池 production 的 Active Stages](../images/webui/spark-webui-active-stages.png)

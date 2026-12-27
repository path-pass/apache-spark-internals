# ApiRequestContext { #ApiRequestContext }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`ApiRequestContext` 是 REST API 资源的[契约](#contract)，让它们能够访问当前的 HTTP 请求、Servlet 上下文和 [UIRoot](#uiRoot)

<span id="contract"></span>

```scala
package org.apache.spark.status.api.v1

trait ApiRequestContext {
  // only required methods that have no implementation
  // the others follow
  @Context
  var servletContext: ServletContext = _

  @Context
  var httpRequest: HttpServletRequest = _
}
```

!!! note

    `ApiRequestContext` 是一个 `private[v1]` 契约。

**ApiRequestContext 契约**

<table markdown="1">
<tr markdown="1">
<th markdown="span">方法</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

`httpRequest`

</td>
<td markdown="block">

<span id="httpRequest"></span> Java Servlet 的 `HttpServletRequest`

`BaseAppResource` 检查当前用户是否有权查看 UI 时使用，即调用 [withUI](BaseAppResource.md#withUI) 和 `checkUIViewPermissions` 时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`servletContext`

</td>
<td markdown="block">

<span id="servletContext"></span> Java Servlet 的 `ServletContext`

获取[当前 UIRoot](#uiRoot) 时使用

</td>
</tr>
</table>

<span id="implementations"></span>

**ApiRequestContexts**

| ApiRequestContext | 说明 |
|---|---|
| [ApiRootResource](ApiRootResource.md) | <span id="ApiRootResource"></span> |
| `ApiStreamingApp` | <span id="ApiStreamingApp"></span> |
| [ApplicationListResource](ApplicationListResource.md) | <span id="ApplicationListResource"></span> |
| [BaseAppResource](BaseAppResource.md) | <span id="BaseAppResource"></span> |
| `SecurityFilter` | <span id="SecurityFilter"></span> |

## 获取当前 UIRoot：`uiRoot` 方法 { #uiRoot }

```scala
uiRoot: UIRoot
```

`uiRoot` 只是请求 `UIRootFromServletContext`（针对给定的 [servletContext](#servletContext)）[获取当前 UIRoot](UIRootFromServletContext.md#getUiRoot)。

!!! note

    以下情况会使用 `uiRoot`：

    * 调用 `BaseAppResource` 的 [withUI](BaseAppResource.md#withUI) 和 `checkUIViewPermissions` 时
    * 调用 `ApplicationListResource` 的 [appList](ApplicationListResource.md#appList) 时
    * 调用 `OneApplicationResource` 的 [getApp](OneApplicationResource.md#getApp) 时
    * 调用 `OneApplicationAttemptResource` 的 [getAttempt](OneApplicationAttemptResource.md#getAttempt) 时
    * 调用 `AbstractApplicationResource` 的 `getEventLogs` 时
    * [PrometheusResource](../webui/PrometheusResource.md) 报告 executor 的指标时

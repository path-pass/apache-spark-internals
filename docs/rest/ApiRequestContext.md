# ApiRequestContext { #ApiRequestContext }

`ApiRequestContext` 是……FIXME 的[契约](#contract)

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

以下情况会使用：……FIXME

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`servletContext`

</td>
<td markdown="block">

<span id="servletContext"></span> Java Servlet 的 `ServletContext`

以下情况会使用：……FIXME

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

    以下情况会使用 `uiRoot`：……FIXME

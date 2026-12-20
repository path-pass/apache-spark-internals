# BaseAppResource { #BaseAppResource }

`BaseAppResource` 为一类 [ApiRequestContext](ApiRequestContext.md) 定义了契约。这类请求上下文支持 [withUI](#withUI)，并可在 URI 路径中使用 [appId](#appId) 和 [attemptId](#attemptId) 这两个路径参数。

<span id="path-params"></span>

**BaseAppResource 的路径参数**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

`appId`

</td>
<td markdown="block">

<span id="appId"></span> `@PathParam("appId")`

以下情况会使用：……FIXME

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`attemptId`

</td>
<td markdown="block">

<span id="attemptId"></span> `@PathParam("attemptId")`

以下情况会使用：……FIXME

</td>
</tr>
</table>

<span id="implementations"></span>

**BaseAppResources**

| BaseAppResource | 说明 |
|---|---|
| [AbstractApplicationResource](AbstractApplicationResource.md) | <span id="AbstractApplicationResource"></span> |
| `BaseStreamingAppResource` | <span id="BaseStreamingAppResource"></span> |
| [StagesResource](StagesResource.md) | <span id="StagesResource"></span> |

!!! note

    `BaseAppResource` 是一个 `private[v1]` 契约。

## `withUI` 方法 { #withUI }

```scala
withUI[T](fn: SparkUI => T): T
```

`withUI`……FIXME

!!! note

    以下情况会使用 `withUI`：……FIXME

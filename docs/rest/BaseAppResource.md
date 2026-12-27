# BaseAppResource { #BaseAppResource }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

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

调用 [withUI](#withUI) 和 `checkUIViewPermissions` 时使用，用于指定应用程序

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`attemptId`

</td>
<td markdown="block">

<span id="attemptId"></span> `@PathParam("attemptId")`

调用 [withUI](#withUI) 和 `checkUIViewPermissions` 时使用，用于指定应用程序尝试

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

    [AbstractApplicationResource](AbstractApplicationResource.md)、[StagesResource](StagesResource.md)、`BaseStreamingAppResource` 和 `SqlResource`（Spark SQL）处理 HTTP 请求时使用 `withUI`。

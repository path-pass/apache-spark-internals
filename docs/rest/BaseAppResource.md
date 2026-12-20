== [[BaseAppResource]] BaseAppResource

`BaseAppResource` 为一类 spark-api-ApiRequestContext.md[ApiRequestContext] 定义了契约。这类请求上下文支持 <<withUI, withUI>>，并可在 URI 路径中使用 <<appId, appId>> 和 <<attemptId, attemptId>> 这两个路径参数。

[[path-params]]
.BaseAppResource 的路径参数
[cols="1,2",options="header",width="100%"]
|===
| 名称
| 说明

| `appId`
| [[appId]] `@PathParam("appId")`

以下情况会使用：……FIXME

| `attemptId`
| [[attemptId]] `@PathParam("attemptId")`

以下情况会使用：……FIXME
|===

[[implementations]]
.BaseAppResources
[cols="1,2",options="header",width="100%"]
|===
| BaseAppResource
| 说明

| spark-api-AbstractApplicationResource.md[AbstractApplicationResource]
| [[AbstractApplicationResource]]

| `BaseStreamingAppResource`
| [[BaseStreamingAppResource]]

| spark-api-StagesResource.md[StagesResource]
| [[StagesResource]]
|===

NOTE: `BaseAppResource` 是一个 `private[v1]` 契约。

=== [[withUI]] `withUI` 方法

[source, scala]
----
withUI[T](fn: SparkUI => T): T
----

`withUI`……FIXME

NOTE: 以下情况会使用 `withUI`：……FIXME

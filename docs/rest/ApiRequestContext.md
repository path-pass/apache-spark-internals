== [[ApiRequestContext]] ApiRequestContext

`ApiRequestContext` 是……FIXME 的<<contract, 契约>>

[[contract]]
[source, scala]
----
package org.apache.spark.status.api.v1

trait ApiRequestContext {
  // only required methods that have no implementation
  // the others follow
  @Context
  var servletContext: ServletContext = _

  @Context
  var httpRequest: HttpServletRequest = _
}
----

NOTE: `ApiRequestContext` 是一个 `private[v1]` 契约。

.ApiRequestContext 契约
[cols="1,2",options="header",width="100%"]
|===
| 方法
| 说明

| `httpRequest`
| [[httpRequest]] Java Servlet 的 `HttpServletRequest`

以下情况会使用：……FIXME

| `servletContext`
| [[servletContext]] Java Servlet 的 `ServletContext`

以下情况会使用：……FIXME
|===

[[implementations]]
.ApiRequestContexts
[cols="1,2",options="header",width="100%"]
|===
| ApiRequestContext
| 说明

| spark-api-ApiRootResource.md[ApiRootResource]
| [[ApiRootResource]]

| `ApiStreamingApp`
| [[ApiStreamingApp]]

| spark-api-ApplicationListResource.md[ApplicationListResource]
| [[ApplicationListResource]]

| spark-api-BaseAppResource.md[BaseAppResource]
| [[BaseAppResource]]

| `SecurityFilter`
| [[SecurityFilter]]
|===

=== [[uiRoot]] 获取当前 UIRoot：`uiRoot` 方法

[source, scala]
----
uiRoot: UIRoot
----

`uiRoot` 只是请求 `UIRootFromServletContext`（针对给定的 <<servletContext, servletContext>>）spark-api-UIRootFromServletContext.md#getUiRoot[获取当前 UIRoot]。

NOTE: 以下情况会使用 `uiRoot`：……FIXME

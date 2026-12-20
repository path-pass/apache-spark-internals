== [[ApiRootResource]] ApiRootResource：/api/v1 URI 处理器

`ApiRootResource` 是 URI 路径 `/v1` 的 spark-api-ApiRequestContext.md[ApiRequestContext]。

`ApiRootResource` 在类级别使用注解 `@Path("/v1")`。它是一个部分 URI 路径模板，相对于部署该资源的服务器的基础 URI、应用程序的上下文根，以及 JAX-RS 运行时所响应的 URL 模式。

TIP: 关于注解 `@Path` 的更多内容，请参阅 [The @Path Annotation and URI Path Templates](https://docs.oracle.com/cd/E19798-01/821-1841/6nmq2cp26/index.html)。

`ApiRootResource`（用包 `org.apache.spark.status.api.v1` 中的 REST 资源和提供者）<<getServletHandler, 注册>>上下文处理器 `/api/*`。

借助注解 `@Path("/v1")`，并在<<getServletHandler, 注册>>上下文处理器 `/api/*` 之后，`ApiRootResource` 为 spark-webui-SparkUI.md#initialize[SparkUI] 和 spark-history-server:HistoryServer.md#initialize[HistoryServer] 处理 URI 路径 `/api/v1` 下各<<paths, 路径>>的 HTTP 请求。

`ApiRootResource`（通过 JAX-RS API）以 JSON 格式提供 Spark 应用程序的指标。

```
// start spark-shell
$ http http://localhost:4040/api/v1/applications
HTTP/1.1 200 OK
Content-Encoding: gzip
Content-Length: 257
Content-Type: application/json
Date: Tue, 05 Jun 2018 18:36:16 GMT
Server: Jetty(9.3.z-SNAPSHOT)
Vary: Accept-Encoding, User-Agent

[
    {
        "attempts": [
            {
                "appSparkVersion": "2.3.1-SNAPSHOT",
                "completed": false,
                "duration": 0,
                "endTime": "1969-12-31T23:59:59.999GMT",
                "endTimeEpoch": -1,
                "lastUpdated": "2018-06-05T15:04:48.328GMT",
                "lastUpdatedEpoch": 1528211088328,
                "sparkUser": "jacek",
                "startTime": "2018-06-05T15:04:48.328GMT",
                "startTimeEpoch": 1528211088328
            }
        ],
        "id": "local-1528211089216",
        "name": "Spark shell"
    }
]

// Fixed in Spark 2.3.1
// https://issues.apache.org/jira/browse/SPARK-24188
$ http http://localhost:4040/api/v1/version
HTTP/1.1 200 OK
Content-Encoding: gzip
Content-Length: 43
Content-Type: application/json
Date: Thu, 14 Jun 2018 08:19:06 GMT
Server: Jetty(9.3.z-SNAPSHOT)
Vary: Accept-Encoding, User-Agent

{
    "spark": "2.3.1"
}
```

[[paths]]
.ApiRootResource 的路径
[cols="1,1,2",options="header",width="100%"]
|===
| 路径
| HTTP 方法
| 说明

| [[applications]] `applications`
|
| [[ApplicationListResource]] 委托给资源类 spark-api-ApplicationListResource.md[ApplicationListResource]

| [[applications_appId]] `applications/\{appId}`
|
| [[OneApplicationResource]] 委托给资源类 spark-api-OneApplicationResource.md[OneApplicationResource]

| [[version]] `version`
| GET
| 用当前 Spark 版本创建一个 `VersionInfo`
|===

=== [[getServletHandler]] 创建上下文处理器 /api/*：`getServletHandler` 方法

[source, scala]
----
getServletHandler(uiRoot: UIRoot): ServletContextHandler
----

`getServletHandler` 为上下文路径 `/api` 创建一个 Jetty `ServletContextHandler`。

NOTE: 由于 REST API 是无状态的，所创建的 Jetty `ServletContextHandler` 不支持 HTTP 会话。

`getServletHandler` 用包 `org.apache.spark.status.api.v1` 中的资源和提供者 创建一个 Jetty `ServletHolder`，然后注册该 `ServletHolder`，使其（在 `/api` 的 `ServletContextHandler` 下）处理上下文路径 `/*`。

`getServletHandler` 用该 `ServletContextHandler` 和输入的 spark-api-UIRoot.md[UIRoot]，调用 `UIRootFromServletContext` 的 spark-api-UIRootFromServletContext.md#setUiRoot[setUiRoot]。

NOTE: 请求 spark-webui-SparkUI.md#initialize[SparkUI] 和 spark-history-server:HistoryServer.md#initialize[HistoryServer] 初始化时，会使用 `getServletHandler`。

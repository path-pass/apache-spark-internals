# ApiRootResource：/api/v1 URI 处理器 { #ApiRootResource }

`ApiRootResource` 是 URI 路径 `/v1` 的 [ApiRequestContext](ApiRequestContext.md)。

`ApiRootResource` 在类级别使用注解 `@Path("/v1")`。它是一个部分 URI 路径模板，相对于部署该资源的服务器的基础 URI、应用程序的上下文根，以及 JAX-RS 运行时所响应的 URL 模式。

!!! tip

    关于注解 `@Path` 的更多内容，请参阅 [The @Path Annotation and URI Path Templates](https://docs.oracle.com/cd/E19798-01/821-1841/6nmq2cp26/index.html)。

`ApiRootResource`（用包 `org.apache.spark.status.api.v1` 中的 REST 资源和提供者）[注册](#getServletHandler)上下文处理器 `/api/*`。

借助注解 `@Path("/v1")`，并在[注册](#getServletHandler)上下文处理器 `/api/*` 之后，`ApiRootResource` 为 [SparkUI](../webui/SparkUI.md#initialize) 和 [HistoryServer](../history-server/HistoryServer.md#initialize) 处理 URI 路径 `/api/v1` 下各[路径](#paths)的 HTTP 请求。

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

<span id="paths"></span>

**ApiRootResource 的路径**

| 路径 | HTTP 方法 | 说明 |
|---|---|---|
| <span id="applications"></span> `applications` |  | <span id="ApplicationListResource"></span> 委托给资源类 [ApplicationListResource](ApplicationListResource.md) |
| <span id="applications_appId"></span> `applications/{appId}` |  | <span id="OneApplicationResource"></span> 委托给资源类 [OneApplicationResource](OneApplicationResource.md) |
| <span id="version"></span> `version` | GET | 用当前 Spark 版本创建一个 `VersionInfo` |

## 创建上下文处理器 /api/*：`getServletHandler` 方法 { #getServletHandler }

```scala
getServletHandler(uiRoot: UIRoot): ServletContextHandler
```

`getServletHandler` 为上下文路径 `/api` 创建一个 Jetty `ServletContextHandler`。

!!! note

    由于 REST API 是无状态的，所创建的 Jetty `ServletContextHandler` 不支持 HTTP 会话。

`getServletHandler` 用包 `org.apache.spark.status.api.v1` 中的资源和提供者 创建一个 Jetty `ServletHolder`，然后注册该 `ServletHolder`，使其（在 `/api` 的 `ServletContextHandler` 下）处理上下文路径 `/*`。

`getServletHandler` 用该 `ServletContextHandler` 和输入的 [UIRoot](UIRoot.md)，调用 `UIRootFromServletContext` 的 [setUiRoot](UIRootFromServletContext.md#setUiRoot)。

!!! note

    请求 [SparkUI](../webui/SparkUI.md#initialize) 和 [HistoryServer](../history-server/HistoryServer.md#initialize) 初始化时，会使用 `getServletHandler`。

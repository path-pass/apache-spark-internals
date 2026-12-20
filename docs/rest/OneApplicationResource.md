== [[OneApplicationResource]] OneApplicationResource：URI applications/appId 的处理器

`OneApplicationResource` 是一种 spark-api-AbstractApplicationResource.md[AbstractApplicationResource]（因此间接地也是一种 spark-api-ApiRequestContext.md[ApiRequestContext]），spark-api-ApiRootResource.md#applications_appId[ApiRootResource] 用它处理 URI 路径 <<root, applications/appId>>。

[[paths]]
.OneApplicationResource 的路径
[cols="1,1,2",options="header",width="100%"]
|===
| 路径
| HTTP 方法
| 说明

| [[root]] `/`
| GET
| <<getApp, getApp>>
|===

```
// start spark-shell
// there should be a single Spark application -- the spark-shell itself
$ http http://localhost:4040/api/v1/applications
HTTP/1.1 200 OK
Content-Encoding: gzip
Content-Length: 255
Content-Type: application/json
Date: Wed, 06 Jun 2018 12:40:33 GMT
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
                "lastUpdated": "2018-06-06T12:30:19.220GMT",
                "lastUpdatedEpoch": 1528288219220,
                "sparkUser": "jacek",
                "startTime": "2018-06-06T12:30:19.220GMT",
                "startTimeEpoch": 1528288219220
            }
        ],
        "id": "local-1528288219790",
        "name": "Spark shell"
    }
]

$ http http://localhost:4040/api/v1/applications/local-1528288219790
HTTP/1.1 200 OK
Content-Encoding: gzip
Content-Length: 255
Content-Type: application/json
Date: Wed, 06 Jun 2018 12:41:43 GMT
Server: Jetty(9.3.z-SNAPSHOT)
Vary: Accept-Encoding, User-Agent

{
    "attempts": [
        {
            "appSparkVersion": "2.3.1-SNAPSHOT",
            "completed": false,
            "duration": 0,
            "endTime": "1969-12-31T23:59:59.999GMT",
            "endTimeEpoch": -1,
            "lastUpdated": "2018-06-06T12:30:19.220GMT",
            "lastUpdatedEpoch": 1528288219220,
            "sparkUser": "jacek",
            "startTime": "2018-06-06T12:30:19.220GMT",
            "startTimeEpoch": 1528288219220
        }
    ],
    "id": "local-1528288219790",
    "name": "Spark shell"
}
```

=== [[getApp]] `getApp` 方法

[source, scala]
----
getApp(): ApplicationInfo
----

`getApp` 根据 spark-api-BaseAppResource.md#appId[appId]，从 spark-api-ApiRequestContext.md#uiRoot[UIRoot] 获取 spark-api-UIRoot.md#getApplicationInfo[应用程序信息]。

最后，如果找到了 `ApplicationInfo`，`getApp` 就返回它，否则报告 `NotFoundException`：

```
unknown app: [appId]
```

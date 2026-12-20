# OneApplicationResource：URI applications/appId 的处理器 { #OneApplicationResource }

`OneApplicationResource` 是一种 [AbstractApplicationResource](AbstractApplicationResource.md)（因此间接地也是一种 [ApiRequestContext](ApiRequestContext.md)），[ApiRootResource](ApiRootResource.md#applications_appId) 用它处理 URI 路径 [applications/appId](#root)。

<span id="paths"></span>

**OneApplicationResource 的路径**

| 路径 | HTTP 方法 | 说明 |
|---|---|---|
| <span id="root"></span> `/` | GET | [getApp](#getApp) |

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

## `getApp` 方法 { #getApp }

```scala
getApp(): ApplicationInfo
```

`getApp` 根据 [appId](BaseAppResource.md#appId)，从 [UIRoot](ApiRequestContext.md#uiRoot) 获取[应用程序信息](UIRoot.md#getApplicationInfo)。

最后，如果找到了 `ApplicationInfo`，`getApp` 就返回它，否则报告 `NotFoundException`：

```
unknown app: [appId]
```

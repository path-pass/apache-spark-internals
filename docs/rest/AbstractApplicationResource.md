== [[AbstractApplicationResource]] AbstractApplicationResource

`AbstractApplicationResource` 是一种 spark-api-BaseAppResource.md[BaseAppResource]，带有一组各<<implementations, 实现>>通用的 <<paths, URI 路径>>。

```
// start spark-shell
$ http http://localhost:4040/api/v1/applications
HTTP/1.1 200 OK
Content-Encoding: gzip
Content-Length: 257
Content-Type: application/json
Date: Tue, 05 Jun 2018 18:46:32 GMT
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

$ http http://localhost:4040/api/v1/applications/local-1528211089216/storage/rdd
HTTP/1.1 200 OK
Content-Length: 3
Content-Type: application/json
Date: Tue, 05 Jun 2018 18:48:00 GMT
Server: Jetty(9.3.z-SNAPSHOT)
Vary: Accept-Encoding, User-Agent

[]

// Execute the following query in spark-shell
spark.range(5).cache.count

$ http http://localhost:4040/api/v1/applications/local-1528211089216/storage/rdd
// output omitted for brevity
```

[[implementations]]
.AbstractApplicationResources
[cols="1,2",options="header",width="100%"]
|===
| AbstractApplicationResource
| 说明

| spark-api-OneApplicationResource.md[OneApplicationResource]
| [[OneApplicationResource]] 处理 `applications/appId` 请求

| spark-api-OneApplicationAttemptResource.md[OneApplicationAttemptResource]
| [[OneApplicationAttemptResource]]
|===

[[paths]]
.AbstractApplicationResource 的路径
[cols="1,1,2",options="header",width="100%"]
|===
| 路径
| HTTP 方法
| 说明

| `allexecutors`
| GET
| <<allExecutorList, allExecutorList>>

| `environment`
| GET
| <<environmentInfo, environmentInfo>>

| `executors`
| GET
| <<executorList, executorList>>

| `jobs`
| GET
| <<jobsList, jobsList>>

| `jobs/{jobId: \\d+}`
| GET
| <<oneJob, oneJob>>

| `logs`
| GET
| <<getEventLogs, getEventLogs>>

| `stages`
|
| <<stages, stages>>

| `storage/rdd/{rddId: \\d+}`
| GET
| <<rddData, rddData>>

| [[storage_rdd]] `storage/rdd`
| GET
| <<rddList, rddList>>
|===

=== [[rddList]] `rddList` 方法

[source, scala]
----
rddList(): Seq[RDDStorageInfo]
----

`rddList`……FIXME

NOTE: 以下情况会使用 `rddList`：……FIXME

=== [[environmentInfo]] `environmentInfo` 方法

[source, scala]
----
environmentInfo(): ApplicationEnvironmentInfo
----

`environmentInfo`……FIXME

NOTE: 以下情况会使用 `environmentInfo`：……FIXME

=== [[rddData]] `rddData` 方法

[source, scala]
----
rddData(@PathParam("rddId") rddId: Int): RDDStorageInfo
----

`rddData`……FIXME

NOTE: 以下情况会使用 `rddData`：……FIXME

=== [[allExecutorList]] `allExecutorList` 方法

[source, scala]
----
allExecutorList(): Seq[ExecutorSummary]
----

`allExecutorList`……FIXME

NOTE: 以下情况会使用 `allExecutorList`：……FIXME

=== [[executorList]] `executorList` 方法

[source, scala]
----
executorList(): Seq[ExecutorSummary]
----

`executorList`……FIXME

NOTE: 以下情况会使用 `executorList`：……FIXME

=== [[oneJob]] `oneJob` 方法

[source, scala]
----
oneJob(@PathParam("jobId") jobId: Int): JobData
----

`oneJob`……FIXME

NOTE: 以下情况会使用 `oneJob`：……FIXME

=== [[jobsList]] `jobsList` 方法

[source, scala]
----
jobsList(@QueryParam("status") statuses: JList[JobExecutionStatus]): Seq[JobData]
----

`jobsList`……FIXME

NOTE: 以下情况会使用 `jobsList`：……FIXME

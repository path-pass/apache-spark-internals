== [[OneApplicationAttemptResource]] OneApplicationAttemptResource

`OneApplicationAttemptResource` 是一种 spark-api-AbstractApplicationResource.md[AbstractApplicationResource]（因此间接地也是一种 spark-api-ApiRequestContext.md[ApiRequestContext]）。

调用 `AbstractApplicationResource` 的 spark-api-AbstractApplicationResource.md#applicationAttempt[applicationAttempt] 时，会使用 `OneApplicationAttemptResource`。

[[paths]]
.OneApplicationAttemptResource 的路径
[cols="1,1,2",options="header",width="100%"]
|===
| 路径
| HTTP 方法
| 说明

| [[root]] `/`
| GET
| <<getAttempt, getAttempt>>
|===

```
// start spark-shell
// there should be a single Spark application -- the spark-shell itself
// CAUTION: FIXME Demo of OneApplicationAttemptResource in Action
```

=== [[getAttempt]] `getAttempt` 方法

[source, scala]
----
getAttempt(): ApplicationAttemptInfo
----

`getAttempt` 根据 spark-api-BaseAppResource.md#appId[appId]，从 spark-api-ApiRequestContext.md#uiRoot[UIRoot] 获取 spark-api-UIRoot.md#getApplicationInfo[应用程序信息]，并在可用的尝试中查找 spark-api-BaseAppResource.md#attemptId[attemptId]。

NOTE: spark-api-BaseAppResource.md#appId[appId] 和 spark-api-BaseAppResource.md#attemptId[attemptId] 是路径参数。

最后，如果找到了 `ApplicationAttemptInfo`，`getAttempt` 就返回它，否则报告 `NotFoundException`：

```
unknown app [appId], attempt [attemptId]
```

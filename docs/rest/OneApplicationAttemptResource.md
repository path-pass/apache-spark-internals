# OneApplicationAttemptResource { #OneApplicationAttemptResource }

`OneApplicationAttemptResource` 是一种 [AbstractApplicationResource](AbstractApplicationResource.md)（因此间接地也是一种 [ApiRequestContext](ApiRequestContext.md)）。

调用 `AbstractApplicationResource` 的 [applicationAttempt](AbstractApplicationResource.md) 时，会使用 `OneApplicationAttemptResource`。

<span id="paths"></span>

**OneApplicationAttemptResource 的路径**

| 路径 | HTTP 方法 | 说明 |
|---|---|---|
| <span id="root"></span> `/` | GET | [getAttempt](#getAttempt) |

```
// start spark-shell
// there should be a single Spark application -- the spark-shell itself
// CAUTION: FIXME Demo of OneApplicationAttemptResource in Action
```

## `getAttempt` 方法 { #getAttempt }

```scala
getAttempt(): ApplicationAttemptInfo
```

`getAttempt` 根据 [appId](BaseAppResource.md#appId)，从 [UIRoot](ApiRequestContext.md#uiRoot) 获取[应用程序信息](UIRoot.md#getApplicationInfo)，并在可用的尝试中查找 [attemptId](BaseAppResource.md#attemptId)。

!!! note

    [appId](BaseAppResource.md#appId) 和 [attemptId](BaseAppResource.md#attemptId) 是路径参数。

最后，如果找到了 `ApplicationAttemptInfo`，`getAttempt` 就返回它，否则报告 `NotFoundException`：

```
unknown app [appId], attempt [attemptId]
```

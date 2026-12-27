# UIRoot：应用程序 UI 信息根容器的契约 { #UIRoot }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`UIRoot` 是[应用程序 UI 信息根容器](#implementations)的[契约](#contract)。

<span id="contract"></span>

```scala
package org.apache.spark.status.api.v1

trait UIRoot {
  // only required methods that have no implementation
  // the others follow
  def withSparkUI[T](appId: String, attemptId: Option[String])(fn: SparkUI => T): T
  def getApplicationInfoList: Iterator[ApplicationInfo]
  def getApplicationInfo(appId: String): Option[ApplicationInfo]
  def securityManager: SecurityManager
}
```

!!! note

    `UIRoot` 是一个 `private[spark]` 契约。

**UIRoot 契约**

| 方法 | 说明 |
|---|---|
| `getApplicationInfo` | <span id="getApplicationInfo"></span> 调用 `OneApplicationResource` 的 [getApp](OneApplicationResource.md#getApp) 和 `OneApplicationAttemptResource` 的 [getAttempt](OneApplicationAttemptResource.md#getAttempt) 时使用 |
| `getApplicationInfoList` | <span id="getApplicationInfoList"></span> 调用 `ApplicationListResource` 的 [appList](ApplicationListResource.md#appList)，以及渲染历史服务器的应用程序列表页面（`HistoryPage`）时，使用带 `max` 和 `filter` 参数的重载方法。`ApplicationCache` 加载应用程序 UI 时，使用无参数的方法，检查应用程序是否已完成 |
| `securityManager` | <span id="securityManager"></span> 调用 `BaseAppResource` 的 [withUI](BaseAppResource.md#withUI)（检查用户权限），以及 `HistoryServer` 挂载应用程序的 UI 时使用（都使用该应用程序的 [SparkUI](../webui/SparkUI.md) 的 `securityManager`）|
| `withSparkUI` | <span id="withSparkUI"></span> 仅在调用 `BaseAppResource` 的 [withUI](BaseAppResource.md#withUI) 时使用 |

<span id="implementations"></span>

**UIRoots**

| UIRoot | 说明 |
|---|---|
| [HistoryServer](../history-server/HistoryServer.md) | <span id="HistoryServer"></span> 为处于活动状态或已完成的 Spark 应用程序（即仍在运行或已经结束的 Spark 应用程序）提供应用程序 UI |
| [SparkUI](../webui/SparkUI.md) | <span id="SparkUI"></span> 为处于活动状态的 Spark 应用程序（即仍在运行的 Spark 应用程序）提供应用程序 UI |

## `writeEventLogs` 方法 { #writeEventLogs }

```scala
writeEventLogs(appId: String, attemptId: Option[String], zipStream: ZipOutputStream): Unit
```

`writeEventLogs`……FIXME

!!! note

    调用 `AbstractApplicationResource` 的 `getEventLogs` 时使用 `writeEventLogs`，即处理 HTTP 请求 `GET logs` 时。

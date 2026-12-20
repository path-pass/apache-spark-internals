# UIRoot：应用程序 UI 信息根容器的契约 { #UIRoot }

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
| `getApplicationInfo` | <span id="getApplicationInfo"></span> 以下情况会使用：……FIXME |
| `getApplicationInfoList` | <span id="getApplicationInfoList"></span> 以下情况会使用：……FIXME |
| `securityManager` | <span id="securityManager"></span> 以下情况会使用：……FIXME |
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

    以下情况会使用 `writeEventLogs`：……FIXME

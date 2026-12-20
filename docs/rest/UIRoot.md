== [[UIRoot]] UIRoot：应用程序 UI 信息根容器的契约

`UIRoot` 是<<implementations, 应用程序 UI 信息根容器>>的<<contract, 契约>>。

[[contract]]
[source, scala]
----
package org.apache.spark.status.api.v1

trait UIRoot {
  // only required methods that have no implementation
  // the others follow
  def withSparkUI[T](appId: String, attemptId: Option[String])(fn: SparkUI => T): T
  def getApplicationInfoList: Iterator[ApplicationInfo]
  def getApplicationInfo(appId: String): Option[ApplicationInfo]
  def securityManager: SecurityManager
}
----

NOTE: `UIRoot` 是一个 `private[spark]` 契约。

.UIRoot 契约
[cols="1,2",options="header",width="100%"]
|===
| 方法
| 说明

| `getApplicationInfo`
| [[getApplicationInfo]] 以下情况会使用：……FIXME

| `getApplicationInfoList`
| [[getApplicationInfoList]] 以下情况会使用：……FIXME

| `securityManager`
| [[securityManager]] 以下情况会使用：……FIXME

| `withSparkUI`
| [[withSparkUI]] 仅在调用 `BaseAppResource` 的 spark-api-BaseAppResource.md#withUI[withUI] 时使用
|===

[[implementations]]
.UIRoots
[cols="1,2",options="header",width="100%"]
|===
| UIRoot
| 说明

| spark-history-server:HistoryServer.md[HistoryServer]
| [[HistoryServer]] 为处于活动状态或已完成的 Spark 应用程序（即仍在运行或已经结束的 Spark 应用程序）提供应用程序 UI

| spark-webui-SparkUI.md[SparkUI]
| [[SparkUI]] 为处于活动状态的 Spark 应用程序（即仍在运行的 Spark 应用程序）提供应用程序 UI
|===

=== [[writeEventLogs]] `writeEventLogs` 方法

[source, scala]
----
writeEventLogs(appId: String, attemptId: Option[String], zipStream: ZipOutputStream): Unit
----

`writeEventLogs`……FIXME

NOTE: 以下情况会使用 `writeEventLogs`：……FIXME

== [[ApplicationCacheOperations]] ApplicationCacheOperations

`ApplicationCacheOperations` 是……FIXME 的<<contract, 契约>>

[[contract]]
[source, scala]
----
package org.apache.spark.deploy.history

trait ApplicationCacheOperations {
  // only required methods that have no implementation
  // the others follow
  def getAppUI(appId: String, attemptId: Option[String]): Option[LoadedAppUI]
  def attachSparkUI(
    appId: String,
    attemptId: Option[String],
    ui: SparkUI,
    completed: Boolean): Unit
  def detachSparkUI(appId: String, attemptId: Option[String], ui: SparkUI): Unit
}
----

NOTE: `ApplicationCacheOperations` 是一个 `private[history]` 契约。

.ApplicationCacheOperations 契约（部分）
[cols="1,2",options="header",width="100%"]
|===
| 方法
| 说明

| `getAppUI`
| [[getAppUI]] spark-webui-SparkUI.md[SparkUI]（Spark 应用程序的 UI）

仅在调用 `ApplicationCache` 的 ApplicationCache.md#loadApplicationEntry[loadApplicationEntry] 时使用

| `attachSparkUI`
| [[attachSparkUI]]

| `detachSparkUI`
| [[detachSparkUI]]
|===

[[implementations]]
NOTE: HistoryServer.md[HistoryServer] 是 Apache Spark 中 <<contract, ApplicationCacheOperations 契约>>唯一已知的实现。

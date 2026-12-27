# ApplicationCacheOperations { #ApplicationCacheOperations }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`ApplicationCacheOperations` 是 [ApplicationCache](ApplicationCache.md) 加载、挂载和卸载 Spark 应用程序 UI 所需操作的[契约](#contract)

<span id="contract"></span>

```scala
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
```

!!! note

    `ApplicationCacheOperations` 是一个 `private[history]` 契约。

**ApplicationCacheOperations 契约（部分）**

<table markdown="1">
<tr markdown="1">
<th markdown="span">方法</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

`getAppUI`

</td>
<td markdown="block">

<span id="getAppUI"></span> [SparkUI](../webui/SparkUI.md)（Spark 应用程序的 UI）

仅在调用 `ApplicationCache` 的 [loadApplicationEntry](ApplicationCache.md#loadApplicationEntry) 时使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`attachSparkUI`

</td>
<td markdown="block">

<span id="attachSparkUI"></span>

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`detachSparkUI`

</td>
<td markdown="block">

<span id="detachSparkUI"></span>

</td>
</tr>
</table>

<span id="implementations"></span>

!!! note

    [HistoryServer](HistoryServer.md) 是 Apache Spark 中 [ApplicationCacheOperations 契约](#contract)唯一已知的实现。

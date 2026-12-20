= CleanerListener

*CleanerListener* 是监听器的抽象。这些监听器可以 core:ContextCleaner.md#attachListener[注册到 ContextCleaner]，在 <<rddCleaned, RDD>>、<<broadcastCleaned, 广播变量>>、<<shuffleCleaned, shuffle>>、<<accumCleaned, 累加器>>和<<checkpointCleaned, 已创建检查点的 RDD>> 被清理时收到通知。

== [[rddCleaned]] rddCleaned 回调方法

[source, scala]
----
rddCleaned(
  rddId: Int): Unit
----

以下情况会使用 rddCleaned：……FIXME

== [[broadcastCleaned]] broadcastCleaned 回调方法

[source, scala]
----
broadcastCleaned(
  broadcastId: Long): Unit
----

以下情况会使用 broadcastCleaned：……FIXME

== [[shuffleCleaned]] shuffleCleaned 回调方法

[source, scala]
----
shuffleCleaned(
  shuffleId: Int,
  blocking: Boolean): Unit
----

以下情况会使用 shuffleCleaned：……FIXME

== [[accumCleaned]] accumCleaned 回调方法

[source, scala]
----
accumCleaned(
  accId: Long): Unit
----

以下情况会使用 accumCleaned：……FIXME

== [[checkpointCleaned]] checkpointCleaned 回调方法

[source, scala]
----
checkpointCleaned(
  rddId: Long): Unit
----

以下情况会使用 checkpointCleaned：……FIXME

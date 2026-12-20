== [[ApplicationCache]] ApplicationCache

`ApplicationCache` 是……FIXME

仅在 HistoryServer.md#appCache[创建] `HistoryServer` 时<<creating-instance, 创建>> `ApplicationCache`。

`ApplicationCache` 使用 [Google Guava 14.0.1](https://github.com/google/guava/wiki/Release14) 库实现内部的 <<appLoader, appLoader>>。

[[internal-registries]]
.ApplicationCache 的内部属性（如注册表、计数器和标志）
[cols="1,2",options="header",width="100%"]
|===
| 名称
| 说明

| `appLoader`
| [[appLoader]] Google Guava 的 [CacheLoader](https://google.github.io/guava/releases/14.0/api/docs/com/google/common/cache/CacheLoader.html)，带有自定义的 ++https://google.github.io/guava/releases/14.0/api/docs/com/google/common/cache/CacheLoader.html#load(K)++[load]，即 <<loadApplicationEntry, loadApplicationEntry>>。

以下情况会使用：……FIXME

| `removalListener`
| [[removalListener]]

| `appCache`
a| [[appCache]] Google Guava 的 [LoadingCache](https://google.github.io/guava/releases/14.0/api/docs/com/google/common/cache/LoadingCache.html)，键为 `CacheKey`，条目为 `CacheEntry`

请求 `ApplicationCache` 执行以下操作时使用：

* 根据 `appId` 和 `attemptId` 获取<<get, 某个 Spark 应用程序已缓存的 UI>>

* FIXME（其他用途）

| `metrics`
| [[metrics]]
|===

=== [[creating-instance]] 创建 ApplicationCache 实例

创建 `ApplicationCache` 需要以下参数：

* [[operations]] ApplicationCacheOperations.md[ApplicationCacheOperations]
* [[retainedApplications]] `retainedApplications`
* [[clock]] `Clock`

`ApplicationCache` 初始化<<internal-registries, 内部注册表和计数器>>。

=== [[loadApplicationEntry]] `loadApplicationEntry` 内部方法

[source, scala]
----
loadApplicationEntry(appId: String, attemptId: Option[String]): CacheEntry
----

`loadApplicationEntry`……FIXME

NOTE: 仅在请求 `ApplicationCache` <<load, 加载缓存条目>>时使用 `loadApplicationEntry`。

=== [[load]] 加载已缓存的 Spark 应用程序 UI：`load` 方法

[source, scala]
----
load(key: CacheKey): CacheEntry
----

NOTE: `load` 是 Google Guava [CacheLoader](https://google.github.io/guava/releases/14.0/api/docs/com/google/common/cache/CacheLoader.html) 的一部分，用于根据 `CacheKey` 为 <<appCache, LoadingCache>> 获取 `CacheEntry`。

`load` 只是用输入 `CacheKey` 的 `appId` 和 `attemptId` 转调 <<loadApplicationEntry, loadApplicationEntry>>。

=== [[get]] 获取 Spark 应用程序已缓存的 UI（CacheEntry）：`get` 方法

[source, scala]
----
get(appId: String, attemptId: Option[String] = None): CacheEntry
----

`get`……FIXME

NOTE: 仅在请求 `ApplicationCache` <<withSparkUI, 在持有应用程序 UI 读锁的情况下执行闭包>>时使用 `get`。

=== [[withSparkUI]] 持有应用程序 UI 读锁时执行闭包：`withSparkUI` 方法

[source, scala]
----
withSparkUI[T](appId: String, attemptId: Option[String])(fn: SparkUI => T): T
----

`withSparkUI`……FIXME

NOTE: 调用 `HistoryServer` 的 HistoryServer.md#withSparkUI[withSparkUI] 和 HistoryServer.md#loadAppUi[loadAppUi] 时，会使用 `withSparkUI`。

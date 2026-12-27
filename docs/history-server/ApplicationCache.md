# ApplicationCache { #ApplicationCache }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`ApplicationCache` 是 [HistoryServer](HistoryServer.md) 中 Spark 应用程序 UI（[SparkUI](../webui/SparkUI.md)）的缓存。缓存的 UI 数量不超过 [retainedApplications](#retainedApplications)。

仅在[创建](HistoryServer.md) `HistoryServer` 时[创建](#creating-instance) `ApplicationCache`。

`ApplicationCache` 使用 [Google Guava 14.0.1](https://github.com/google/guava/wiki/Release14) 库实现内部的 [appLoader](#appLoader)。

<span id="internal-registries"></span>

**ApplicationCache 的内部属性（如注册表、计数器和标志）**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

`appLoader`

</td>
<td markdown="block">

<span id="appLoader"></span> Google Guava 的 [CacheLoader](https://google.github.io/guava/releases/14.0/api/docs/com/google/common/cache/CacheLoader.html)，带有自定义的 [load](https://google.github.io/guava/releases/14.0/api/docs/com/google/common/cache/CacheLoader.html#load(K))，即 [loadApplicationEntry](#loadApplicationEntry)。

创建 [appCache](#appCache) 时使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`removalListener`

</td>
<td markdown="block">

<span id="removalListener"></span>

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`appCache`

</td>
<td markdown="block">

<span id="appCache"></span> Google Guava 的 [LoadingCache](https://google.github.io/guava/releases/14.0/api/docs/com/google/common/cache/LoadingCache.html)，键为 `CacheKey`，条目为 `CacheEntry`

请求 `ApplicationCache` 执行以下操作时使用：

* 根据 `appId` 和 `attemptId` 获取[某个 Spark 应用程序已缓存的 UI](#get)

* FIXME（其他用途）

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`metrics`

</td>
<td markdown="block">

<span id="metrics"></span>

</td>
</tr>
</table>

## 创建 ApplicationCache 实例 { #creating-instance }

创建 `ApplicationCache` 需要以下参数：

* <span id="operations"></span> [ApplicationCacheOperations](ApplicationCacheOperations.md)
* <span id="retainedApplications"></span> `retainedApplications`
* <span id="clock"></span> `Clock`

`ApplicationCache` 初始化[内部注册表和计数器](#internal-registries)。

## `loadApplicationEntry` 内部方法 { #loadApplicationEntry }

```scala
loadApplicationEntry(appId: String, attemptId: Option[String]): CacheEntry
```

`loadApplicationEntry`……FIXME

!!! note

    仅在请求 `ApplicationCache` [加载缓存条目](#load)时使用 `loadApplicationEntry`。

## 加载已缓存的 Spark 应用程序 UI：`load` 方法 { #load }

```scala
load(key: CacheKey): CacheEntry
```

!!! note

    `load` 是 Google Guava [CacheLoader](https://google.github.io/guava/releases/14.0/api/docs/com/google/common/cache/CacheLoader.html) 的一部分，用于根据 `CacheKey` 为 [LoadingCache](#appCache) 获取 `CacheEntry`。

`load` 只是用输入 `CacheKey` 的 `appId` 和 `attemptId` 转调 [loadApplicationEntry](#loadApplicationEntry)。

## 获取 Spark 应用程序已缓存的 UI（CacheEntry）：`get` 方法 { #get }

```scala
get(appId: String, attemptId: Option[String] = None): CacheEntry
```

`get`……FIXME

!!! note

    仅在请求 `ApplicationCache` [在持有应用程序 UI 读锁的情况下执行闭包](#withSparkUI)时使用 `get`。

## 持有应用程序 UI 读锁时执行闭包：`withSparkUI` 方法 { #withSparkUI }

```scala
withSparkUI[T](appId: String, attemptId: Option[String])(fn: SparkUI => T): T
```

`withSparkUI`……FIXME

!!! note

    调用 `HistoryServer` 的 [withSparkUI](HistoryServer.md) 和 [loadAppUi](HistoryServer.md) 时，会使用 `withSparkUI`。

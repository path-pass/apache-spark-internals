# HistoryAppStatusStore { #historyappstatusstore }

`HistoryAppStatusStore` 是 [Spark 历史服务器](index.md)中供 [SparkUI](../webui/SparkUI.md) 使用的 [AppStatusStore](../status/AppStatusStore.md)。

## 创建实例 { #creating-instance }

创建 `HistoryAppStatusStore` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="store"> [KVStore](../core/KVStore.md)

以下情况会创建 `HistoryAppStatusStore`：

* 从 `FsHistoryProvider` 获取（Spark 应用程序的）[SparkUI](FsHistoryProvider.md#getAppUI) 时

## <span id="logUrlHandler"> ExecutorLogUrlHandler { #executorlogurlhandler }

```scala
logUrlHandler: ExecutorLogUrlHandler
```

[创建](#creating-instance)时，`HistoryAppStatusStore` 会根据 [logUrlPattern](#logUrlPattern) 创建一个 [ExecutorLogUrlHandler](../executor/ExecutorLogUrlHandler.md)。

调用 `HistoryAppStatusStore` 的 [replaceLogUrls](#replaceLogUrls) 时会使用它。

## <span id="executorList"> executorList { #executorlist }

```scala
executorList(
  exec: v1.ExecutorSummary,
  urlPattern: String): v1.ExecutorSummary
```

`executorList`……FIXME

`executorList` 是 [AppStatusStore](../status/AppStatusStore.md#executorList) 抽象的一部分。

## <span id="executorSummary"> executorSummary { #executorsummary }

```scala
executorSummary(
  executorId: String): v1.ExecutorSummary
```

`executorSummary`……FIXME

`executorSummary` 是 [AppStatusStore](../status/AppStatusStore.md#executorSummary) 抽象的一部分。

## <span id="replaceLogUrls"> replaceLogUrls { #replacelogurls }

```scala
replaceLogUrls(
  exec: v1.ExecutorSummary,
  urlPattern: String): v1.ExecutorSummary
```

`replaceLogUrls`……FIXME

调用 `HistoryAppStatusStore` 的 [executorList](#executorList) 和 [executorSummary](#executorSummary) 时，会使用 `replaceLogUrls`。

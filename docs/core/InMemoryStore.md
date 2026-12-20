# InMemoryStore { #inmemorystore }

`InMemoryStore` 是一种 [KVStore](KVStore.md)。

## 创建实例 { #creating-instance }

创建 `InMemoryStore` 不需要参数。

以下情况会创建 `InMemoryStore`：

* [创建](../history-server/FsHistoryProvider.md#listing) `FsHistoryProvider` 以及调用其 [createInMemoryStore](../history-server/FsHistoryProvider.md#createInMemoryStore) 时
* 使用 `AppStatusStore` 工具[为运行中的 Spark 应用程序创建 AppStatusStore](../status/AppStatusStore.md#createLiveStore) 时

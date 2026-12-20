# ElementTrackingStore { #elementtrackingstore }

`ElementTrackingStore` 是一种 [KVStore](../core/KVStore.md)，它跟踪[存储](#store)中特定类型实体（_元素_）的数量，并在数量达到阈值时触发相应操作。

## 创建实例 { #creating-instance }

创建 `ElementTrackingStore` 需要以下参数：

* <span id="store"> [KVStore](../core/KVStore.md)
* <span id="conf"> [SparkConf](../SparkConf.md)

以下情况会创建 `ElementTrackingStore`：

* 调用 `AppStatusStore` 的 [createLiveStore](AppStatusStore.md#createLiveStore) 时
* 调用 `FsHistoryProvider` 的 [rebuildAppStore](../history-server/FsHistoryProvider.md#rebuildAppStore) 时

## <span id="write"> 向存储写入值 { #writing-value-to-store }

```scala
write(
  value: Any): Unit
```

`write` 是 [KVStore](../core/KVStore.md#write) 抽象的一部分。

`write` 请求 [KVStore](#store) [写入该值](../core/KVStore.md#write)

## <span id="write-checkTriggers"> 向存储写入值并检查触发器 { #writing-value-to-store-and-checking-triggers }

```scala
write(
  value: Any,
  checkTriggers: Boolean): WriteQueueResult
```

`write` [写入该值](#write)。

`write`……FIXME

以下情况会使用 `write`：

* 调用 `LiveEntity` 的 [write](LiveEntity.md#write) 时
* 调用 `StreamingQueryStatusListener`（Spark Structured Streaming）的 `onQueryStarted` 和 `onQueryTerminated` 时

## <span id="view"> 创建特定实体的视图 { #creating-view-of-specific-entities }

```scala
view[T](
  klass: Class[T]): KVStoreView[T]
```

`view` 是 [KVStore](../core/KVStore.md#view) 抽象的一部分。

`view` 从 [KVStore](#store) 获取 `klass` 实体的[视图](../core/KVStore.md#view)。

## <span id="addTrigger"> 注册触发器 { #registering-trigger }

```scala
addTrigger(
  klass: Class[_],
  threshold: Long)(
  action: Long => Unit): Unit
```

`addTrigger`……FIXME

以下情况会使用 `addTrigger`：

* [创建](AppStatusListener.md#kvstore) `AppStatusListener` 时
* 创建 `HiveThriftServer2Listener`（Spark Thrift Server）时
* 创建 `SQLAppStatusListener`（Spark SQL）时
* 创建 `StreamingQueryStatusListener`（Spark Structured Streaming）时

# ListenerBus { #listenerbus }

`ListenerBus` 是[事件总线](#implementations)的[抽象](#contract)，可以[把调度事件通知给监听器](#doPostEvent)。

## 契约 { #contract }

### <span id="doPostEvent"> 把事件通知给监听器 { #notifying-listener-about-event }

```scala
doPostEvent(
  listener: L,
  event: E): Unit
```

调用 `ListenerBus` 的 [postToAll](#postToAll) 时使用

## 实现 { #implementations }

* ExecutionListenerBus
* ExternalCatalogWithListener
* [SparkListenerBus](SparkListenerBus.md)
* StreamingListenerBus
* StreamingQueryListenerBus

## <span id="postToAll"> 把事件发布给所有监听器 { #posting-event-to-all-listeners }

```scala
postToAll(
  event: E): Unit
```

`postToAll`……FIXME

以下情况会使用 `postToAll`：

* 请求 `AsyncEventQueue` 分发事件时
* 请求 `ReplayListenerBus` [重放事件](history-server/ReplayListenerBus.md#replay)时

## <span id="addListener"> 注册监听器 { #registering-listener }

```scala
addListener(
  listener: L): Unit
```

`addListener`……FIXME

以下情况会使用 `addListener`：

* 调用 `LiveListenerBus` 的 [addToQueue](scheduler/LiveListenerBus.md#addToQueue) 时
* 调用 `EventLogFileCompactor` 的 `initializeBuilders` 时
* 调用 `FsHistoryProvider` 的 [doMergeApplicationListing](history-server/FsHistoryProvider.md#doMergeApplicationListing) 和 [rebuildAppStore](history-server/FsHistoryProvider.md#rebuildAppStore) 时

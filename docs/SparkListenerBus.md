# SparkListenerBus { #sparklistenerbus }

`SparkListenerBus` 扩展了[事件总线](#implementations)的抽象 [ListenerBus](ListenerBus.md)，用于将 [SparkListenerEvent](SparkListenerEvent.md) 通知给 [SparkListenerInterface](SparkListenerInterface.md)。

# <span id="doPostEvent"> 把事件发布给 SparkListener { #posting-event-to-sparklistener }

```scala
doPostEvent(
  listener: SparkListenerInterface,
  event: SparkListenerEvent): Unit
```

`doPostEvent` 是 [ListenerBus](ListenerBus.md#doPostEvent) 抽象的一部分。

`doPostEvent` 把 [SparkListenerEvent](SparkListenerEvent.md) 通知给指定的 [SparkListenerInterface](SparkListenerInterface.md)。

`doPostEvent` 调用 [SparkListenerInterface](SparkListenerInterface.md) 中与该事件对应的方法，没有对应方法时退回到 [onOtherEvent](SparkListenerInterface.md#onOtherEvent)。

## 实现 { #implementations }

* `AsyncEventQueue`
* [ReplayListenerBus](history-server/ReplayListenerBus.md)

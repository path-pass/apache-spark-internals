# BroadcastFactory { #broadcastfactory }

`BroadcastFactory` 是[广播变量工厂](#implementations)的[抽象](#contract)，[BroadcastManager](BroadcastManager.md) 用它[创建](#newBroadcast)或[删除](#unbroadcast)（_unbroadcast_）广播变量。

## 契约 { #contract }

### 初始化 { #initialize }

```scala
initialize(
  isDriver: Boolean,
  conf: SparkConf): Unit
```

??? warning "过程"
    `initialize` 是一个过程（返回 `Unit`），所以 *过程里发生的事，就留在过程里*（化用[内华达州拉斯维加斯以前的广告语](https://idioms.thefreedictionary.com/what+happens+in+Vegas+stays+in+Vegas)）。

参见：

* [TorrentBroadcastFactory](TorrentBroadcastFactory.md#initialize)

以下情况会使用：

* 调用 `BroadcastManager` 的 [initialize](BroadcastManager.md#initialize) 时

### 创建广播变量 { #newBroadcast }

```scala
newBroadcast[T: ClassTag](
  value: T,
  isLocal: Boolean,
  id: Long,
  serializedOnly: Boolean = false): Broadcast[T]
```

参见：

* [TorrentBroadcastFactory](TorrentBroadcastFactory.md#newBroadcast)

以下情况会使用：

* 向 `BroadcastManager` 请求[新的广播变量](BroadcastManager.md#newBroadcast)时

### 停止 { #stop }

```scala
stop(): Unit
```

??? warning "过程"
    `stop` 是一个过程（返回 `Unit`），所以 *过程里发生的事，就留在过程里*（化用[内华达州拉斯维加斯以前的广告语](https://idioms.thefreedictionary.com/what+happens+in+Vegas+stays+in+Vegas)）。

参见：

* [TorrentBroadcastFactory](TorrentBroadcastFactory.md#stop)

以下情况会使用：

* 调用 `BroadcastManager` 的 [stop](BroadcastManager.md#stop) 时

### 删除广播变量 { #unbroadcast }

```scala
unbroadcast(
  id: Long,
  removeFromDriver: Boolean,
  blocking: Boolean): Unit
```

??? warning "过程"
    `unbroadcast` 是一个过程（返回 `Unit`），所以 *过程里发生的事，就留在过程里*（化用[内华达州拉斯维加斯以前的广告语](https://idioms.thefreedictionary.com/what+happens+in+Vegas+stays+in+Vegas)）。

参见：

* [TorrentBroadcastFactory](TorrentBroadcastFactory.md#unbroadcast)

以下情况会使用：

* 请求 `BroadcastManager` [删除广播变量](BroadcastManager.md#unbroadcast)（_unbroadcast_）时

## 实现 { #implementations }

* [TorrentBroadcastFactory](TorrentBroadcastFactory.md)

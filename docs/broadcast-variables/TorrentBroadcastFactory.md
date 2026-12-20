# TorrentBroadcastFactory { #torrentbroadcastfactory }

`TorrentBroadcastFactory` 是创建 [TorrentBroadcast](TorrentBroadcast.md) 的 [BroadcastFactory](BroadcastFactory.md)。

!!! note
    从 [Spark 2.0](https://issues.apache.org/jira/browse/SPARK-12588) 起，`TorrentBroadcastFactory` 是唯一已知的 [BroadcastFactory](BroadcastFactory.md)。

## 创建实例 { #creating-instance }

创建 `TorrentBroadcastFactory` 不需要任何参数。

`TorrentBroadcastFactory` 是为 [BroadcastManager](BroadcastManager.md#broadcastFactory) 创建的。

## 创建广播变量 { #newBroadcast }

??? note "BroadcastFactory"

    ```scala
    newBroadcast[T: ClassTag](
      value_ : T,
      isLocal: Boolean,
      id: Long,
      serializedOnly: Boolean = false): Broadcast[T]
    ```

    `newBroadcast` 是 [BroadcastFactory](BroadcastFactory.md#newBroadcast) 抽象的一部分。

`newBroadcast` 用给定的 `value_` 和 `id` 创建一个新的 [TorrentBroadcast](TorrentBroadcast.md)（忽略 `isLocal`）。

## 删除广播变量 { #unbroadcast }

??? note "BroadcastFactory"

    ```scala
    unbroadcast(
      id: Long,
      removeFromDriver: Boolean,
      blocking: Boolean): Unit
    ```

    `unbroadcast` 是 [BroadcastFactory](BroadcastFactory.md#unbroadcast) 抽象的一部分。

`unbroadcast` [移除与该广播变量（由 `id` 标识）关联的所有持久化状态](TorrentBroadcast.md#unpersist)。

## 初始化 { #initialize }

??? note "BroadcastFactory"

    ```scala
    initialize(
      isDriver: Boolean,
      conf: SparkConf): Unit
    ```

    `initialize` 是 [BroadcastFactory](BroadcastFactory.md#initialize) 抽象的一部分。

`initialize` 什么也不做（*noop*）。

## 停止 { #stop }

??? note "BroadcastFactory"

    ```scala
    stop(): Unit
    ```

    `stop` 是 [BroadcastFactory](BroadcastFactory.md#stop) 抽象的一部分。

`stop` 什么也不做（*noop*）。

# Broadcast { #broadcast }

`Broadcast[T]` 是[广播变量](#implementations)的[抽象](#contract)，其[值](#value)的类型为 `T`。

## 契约 { #contract }

### <span id="doDestroy"> 销毁变量 { #destroying-variable }

```scala
doDestroy(
  blocking: Boolean): Unit
```

销毁与该广播变量相关的所有数据和元数据

以下情况会使用：

* 调用 `Broadcast` 的 [destroy](#destroy) 时

### <span id="doUnpersist"> 取消持久化变量 { #unpersisting-variable }

```scala
doUnpersist(
  blocking: Boolean): Unit
```

删除该广播值在 executor 上的缓存副本

以下情况会使用：

* 调用 `Broadcast` 的 [unpersist](#unpersist) 时

### <span id="getValue"> 广播值 { #broadcast-value }

```scala
getValue(): T
```

获取广播值

以下情况会使用：

* 从 `Broadcast` 获取 [value](#value) 时

## 实现 { #implementations }

* [TorrentBroadcast](TorrentBroadcast.md)

## 创建实例 { #creating-instance }

创建 `Broadcast` 需要以下参数：

* <span id="id"> 唯一标识符

??? note "抽象类"
    `Broadcast` 是抽象类，不能直接创建，只能通过[具体的 Broadcast](#implementations) 间接创建。

## <span id="Serializable"> Serializable { #serializable }

`Broadcast` 实现了 `Serializable`（[Java]({{ java.api }}/java/io/Serializable.html)），因此可以被序列化（*转换* 为字节）并通过网络从 driver 发送到 executor。

## <span id="destroy"> 销毁 { #destroying }

```scala
destroy(): Unit // (1)
destroy(
  blocking: Boolean): Unit
```

1. 非阻塞销毁（`blocking` 为 `false`）

`destroy` 移除与该广播变量关联的持久化数据和元数据。

!!! note
    广播变量一旦被销毁，就不能再使用。

## <span id="unpersist"> 取消持久化 { #unpersisting }

```scala
unpersist(): Unit // (1)
unpersist(
  blocking: Boolean): Unit
```

1. 非阻塞取消持久化（`blocking` 为 `false`）

`unpersist`……FIXME

## <span id="value"> 广播值 { #brodcast-value }

```scala
value: T
```

`value` [确认广播变量未被销毁](#assertValid)，然后[获取值](#getValue)。

## <span id="toString"> 文本表示 { #text-representation }

```scala
toString: String
```

`toString` 按如下格式使用 [id](#id)：

```text
Broadcast([id])
```

## <span id="assertValid"><span id="_isValid"> 有效性校验 { #validation }

在[销毁](#destroy)之前，`Broadcast` 始终 **有效**。

[销毁](#destroy) `Broadcast` 后，如果再获取其 [value](#value)，或调用其 [unpersist](#unpersist) 或 [destroy](#destroy) 方法，`Broadcast` 就会抛出包含其[文本表示](#toString)的 `SparkException`：

```text
Attempted to use [toString] after it was destroyed ([destroySite])
```

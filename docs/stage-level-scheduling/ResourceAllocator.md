# ResourceAllocator { #resourceallocator }

`ResourceAllocator` 是对[资源分配器](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### <span id="resourceAddresses"> resourceAddresses { #resourceaddresses }

```scala
resourceAddresses: Seq[String]
```

以下情况会使用：

* 从 `ResourceAllocator` 获取 [addressAvailabilityMap](#addressAvailabilityMap) 时

### <span id="resourceName"> resourceName { #resourcename }

```scala
resourceName: String
```

以下情况会使用：

* 调用 `ResourceAllocator` 的 [acquire](#acquire) 和 [release](#release) 获取和释放地址时

### <span id="slotsPerAddress"> slotsPerAddress { #slotsperaddress }

```scala
slotsPerAddress: Int
```

以下情况会使用：

* 从 `ResourceAllocator` 获取 [addressAvailabilityMap](#addressAvailabilityMap) 和 [assignedAddrs](#assignedAddrs)，以及调用其 [release](#release) 时

## 实现 { #implementations }

* [ExecutorResourceInfo](ExecutorResourceInfo.md)
* `WorkerResourceInfo`（[Spark Standalone]({{ book.spark_standalone }})）

## <span id="acquire"> 获取地址 { #acquiring-addresses }

```scala
acquire(
  addrs: Seq[String]): Unit
```

`acquire`……FIXME

以下情况会使用 `acquire`：

* 调用 `DriverEndpoint` 的 [launchTasks](../scheduler/DriverEndpoint.md#launchTasks) 时
* 调用 `WorkerResourceInfo`（Spark Standalone）的 `acquire` 和 `recoverResources` 时

## <span id="release"> 释放地址 { #releasing-addresses }

```scala
release(
  addrs: Seq[String]): Unit
```

`release`……FIXME

以下情况会使用 `release`：

* 请求 `DriverEndpoint` [处理 StatusUpdate 事件](../scheduler/DriverEndpoint.md#StatusUpdate)时
* 调用 `WorkerInfo`（Spark Standalone）的 `releaseResources` 时

## <span id="assignedAddrs"> assignedAddrs { #assignedaddrs }

```scala
assignedAddrs: Seq[String]
```

`assignedAddrs`……FIXME

以下情况会使用 `assignedAddrs`：

* 从 `WorkerInfo`（Spark Standalone）获取 `resourcesInfoUsed` 时

## <span id="availableAddrs"> availableAddrs { #availableaddrs }

```scala
availableAddrs: Seq[String]
```

`availableAddrs`……FIXME

以下情况会使用 `availableAddrs`：

* 从 `WorkerInfo`（Spark Standalone）获取 `resourcesInfoFree` 时
* 调用 `WorkerResourceInfo`（Spark Standalone）的 `acquire` 和 `resourcesAmountFree` 时
* 调用 `DriverEndpoint` 的 [makeOffers](../scheduler/DriverEndpoint.md#makeOffers) 时

## <span id="addressAvailabilityMap"> addressAvailabilityMap { #addressavailabilitymap }

```scala
addressAvailabilityMap: Seq[String]
```

`addressAvailabilityMap`……FIXME

??? note "惰性值"
    `addressAvailabilityMap` 是一个 Scala **惰性值**（lazy value），保证初始化代码只执行一次（在第一次访问时），此后计算出的值不再改变。

    详见 [Scala Language Specification]({{ scala.spec }}/05-classes-and-objects.html#lazy)。

以下情况会使用 `addressAvailabilityMap`：

* 调用 `ResourceAllocator` 的 [availableAddrs](#availableAddrs)、[assignedAddrs](#assignedAddrs)、[acquire](#acquire)、[release](#release) 时

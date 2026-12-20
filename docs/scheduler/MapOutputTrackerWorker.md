# MapOutputTrackerWorker { #mapoutputtrackerworker }

`MapOutputTrackerWorker` 是 executor 上的 [MapOutputTracker](MapOutputTracker.md)。

`MapOutputTrackerWorker` 使用 Java 提供的线程安全的 [java.util.concurrent.ConcurrentHashMap]({{ java.api }}/java/util/concurrent/ConcurrentHashMap.html) 作为内部缓存 [mapStatuses](MapOutputTracker.md#mapStatuses)。每当缓存查找未命中时，就会从 driver 上的 [MapOutputTrackerMaster](MapOutputTrackerMaster.md) 拉取 map 输出。

## 查找 Shuffle Map 输出 { #getStatuses }

```scala
getStatuses(
  shuffleId: Int): Array[MapStatus]
```

`getStatuses` 在内部缓存 mapStatuses 中查找输入 `shuffleId` 对应的 [MapStatus](MapStatus.md)；如果找不到，就通过 RPC 从远程的 [MapOutputTrackerMaster](MapOutputTrackerMaster.md) 拉取相应的 MapStatus。

在内部，`getStatuses` 首先查询内部缓存 `mapStatuses`，如果找到就返回 map 输出。

如果在内部缓存 `mapStatuses` 中没有找到，日志中会出现以下 INFO 消息：

```
Don't have map outputs for shuffle [id], fetching them
```

如果内部注册表 `fetching` 显示有其他进程正在拉取该 `shuffleId` 的 map 输出，`getStatuses` 会等待其完成。

如果没有其他进程在拉取这些 map 输出，`getStatuses` 会把传入的 `shuffleId` 注册到内部注册表 `fetching` 中。该注册表记录正在拉取的 shuffle map 输出。

日志中会出现以下 INFO 消息：

```
Doing the fetch; tracker endpoint = [trackerEndpoint]
```

`getStatuses` 针对输入的 `shuffleId` 向 trackerEndpoint 发送一条 `GetMapOutputStatuses` 远程 RPC 消息，期望收到 `Array[Byte]` 类型的响应。

!!! note

    `getStatuses` 远程请求 shuffle map 输出时会设置超时时间，并在需要时重试。参见 [RpcEndpointRef](../rpc/RpcEndpointRef.md)。

`getStatuses` 反序列化 map 输出状态，并把结果记录到内部缓存 `mapStatuses` 中。

日志中会出现以下 INFO 消息：

```
Got the output locations
```

`getStatuses` 从内部注册表 `fetching` 中移除输入的 `shuffleId`。

日志中会出现以下 DEBUG 消息：

```
Fetching map output statuses for shuffle [id] took [time] ms
```

如果 `getStatuses` 在本地和远程都找不到传入的 `shuffleId` 对应的 map 输出位置，就会记录如下 ERROR 日志，并抛出 `MetadataFetchFailedException`。

```
Missing all output locations for shuffle [id]
```

!!! note

    调用 MapOutputTracker 的 getMapSizesByExecutorId，或由 MapOutputTracker 计算 `ShuffleDependency` 的统计信息时，会使用 `getStatuses`。

## 日志 { #logging }

为 `org.apache.spark.MapOutputTrackerWorker` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```
log4j.logger.org.apache.spark.MapOutputTrackerWorker=ALL
```

参见[日志](../spark-logging.md)。

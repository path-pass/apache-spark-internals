# ShuffleExecutorComponents { #shuffleexecutorcomponents }

`ShuffleExecutorComponents` 是对 [executor 端的 shuffle 构建器](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### <span id="createMapOutputWriter"> createMapOutputWriter { #createmapoutputwriter }

```java
ShuffleMapOutputWriter createMapOutputWriter(
  int shuffleId,
  long mapTaskId,
  int numPartitions) throws IOException
```

创建一个 [ShuffleMapOutputWriter](ShuffleMapOutputWriter.md)

以下情况会使用：

* 请求 `BypassMergeSortShuffleWriter` [写入记录](BypassMergeSortShuffleWriter.md#write)时
* 调用 `UnsafeShuffleWriter` 的 [mergeSpills](UnsafeShuffleWriter.md#mergeSpills) 和 [mergeSpillsUsingStandardWriter](UnsafeShuffleWriter.md#mergeSpillsUsingStandardWriter) 时
* 请求 `SortShuffleWriter` [写入记录](SortShuffleWriter.md#write)时

### <span id="createSingleFileMapOutputWriter"> createSingleFileMapOutputWriter { #createsinglefilemapoutputwriter }

```java
Optional<SingleSpillShuffleMapOutputWriter> createSingleFileMapOutputWriter(
  int shuffleId,
  long mapId) throws IOException
```

创建一个 [SingleSpillShuffleMapOutputWriter](SingleSpillShuffleMapOutputWriter.md)

默认：空

以下情况会使用：

* 调用 `UnsafeShuffleWriter` 的 [mergeSpills](UnsafeShuffleWriter.md#mergeSpills) 时

### <span id="initializeExecutor"> initializeExecutor { #initializeexecutor }

```java
void initializeExecutor(
  String appId,
  String execId,
  Map<String, String> extraConfigs);
```

以下情况会使用：

* 使用 `SortShuffleManager` 工具执行 [loadShuffleExecutorComponents](SortShuffleManager.md#loadShuffleExecutorComponents) 时

## 实现 { #implementations }

* [LocalDiskShuffleExecutorComponents](LocalDiskShuffleExecutorComponents.md)

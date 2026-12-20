# MemoryStore { #memorystore }

`MemoryStore` 为 [BlockManager](BlockManager.md#memoryStore) 管理内存中的[数据块](#entries)。

![MemoryStore 与 BlockManager](../images/storage/MemoryStore-BlockManager.png)

## 创建实例 { #creating-instance }

创建 `MemoryStore` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* [BlockInfoManager](#blockInfoManager)
* <span id="serializerManager"> [SerializerManager](../serializer/SerializerManager.md)
* <span id="memoryManager"> [MemoryManager](../memory/MemoryManager.md)
* <span id="blockEvictionHandler"> [BlockEvictionHandler](BlockEvictionHandler.md)

以下情况会创建 `MemoryStore`：

* [创建](BlockManager.md#memoryStore) `BlockManager` 时

![创建 MemoryStore](../images/storage/spark-MemoryStore.png)

## <span id="entries"><span id="MemoryEntry"><span id="contains"> 数据块 { #blocks }

```scala
entries: LinkedHashMap[BlockId, MemoryEntry[_]]
```

[创建](#creating-instance) `MemoryStore` 时，它会创建一个存放数据块的 `LinkedHashMap`（[Java]({{ java.api }}/java/util/LinkedHashMap.html)），按 [BlockId](BlockId.md) 存放 `MemoryEntries`。

`entries` 使用 **访问顺序** 排序模式，迭代顺序就是各条目最近一次被访问的顺序，从最久未访问到最近访问。因此，请求 `MemoryStore` [驱逐数据块](#evictBlocksToFreeSpace)时，会采用 **LRU 缓存** 的驱逐策略。

`MemoryEntries` 在 [putBytes](#putBytes) 和 [putIterator](#putIterator) 中添加。

`MemoryEntries` 在 [remove](#remove)、[clear](#clear) 以及[驱逐数据块以释放内存](#evictBlocksToFreeSpace)时移除。

### <span id="DeserializedMemoryEntry"> DeserializedMemoryEntry { #deserializedmemoryentry }

`DeserializedMemoryEntry` 是用于数据块值的 `MemoryEntry`，包含以下内容：

* `Array[T]`，用于存放值
* `size`
* 内存模式 `ON_HEAP`

### <span id="SerializedMemoryEntry"> SerializedMemoryEntry { #serializedmemoryentry }

`SerializedMemoryEntry` 是用于数据块字节的 `MemoryEntry`，包含以下内容：

* `ChunkedByteBuffer`，用于存放序列化后的值
* `size`
* `MemoryMode`

## <span id="unrollMemoryThreshold"> spark.storage.unrollMemoryThreshold { #sparkstorageunrollmemorythreshold }

执行以下操作时，`MemoryStore` 会使用配置属性 [spark.storage.unrollMemoryThreshold](../configuration-properties.md#spark.storage.unrollMemoryThreshold)：

* [putIterator](#putIterator)
* [putIteratorAsBytes](#putIteratorAsBytes)

## <span id="evictBlocksToFreeSpace"> 驱逐数据块 { #evicting-blocks }

```scala
evictBlocksToFreeSpace(
  blockId: Option[BlockId],
  space: Long,
  memoryMode: MemoryMode): Long
```

`evictBlocksToFreeSpace` 在注册表 [entries](#entries) 中从最久未访问的数据块开始，依次查找要驱逐的数据块，直到所选数据块可释放的内存达到 `space` 指定的大小，或已遍历所有数据块为止。

完成后，`evictBlocksToFreeSpace` 返回释放的内存量。

如果有足够的数据块可以删除以释放内存，`evictBlocksToFreeSpace` 会记录如下 INFO 日志：

```text
[n] blocks selected for dropping ([freedMemory]) bytes)
```

`evictBlocksToFreeSpace` 逐个[删除这些数据块](#dropBlock)。

`evictBlocksToFreeSpace` 会记录如下 INFO 日志：

```text
After dropping [n] blocks, free memory is [memory]
```

如果可供删除的数据块不足以为给定的数据块（如有）腾出空间，`evictBlocksToFreeSpace` 会记录如下 INFO 日志：

```text
Will not store [blockId]
```

以下情况会使用 `evictBlocksToFreeSpace`：

* 请求 `StorageMemoryPool` [获取内存](../memory/StorageMemoryPool.md#acquireMemory)以及[释放空间以收缩内存池](../memory/StorageMemoryPool.md#freeSpaceToShrinkPool)时

### <span id="dropBlock"> 删除数据块 { #dropping-block }

```scala
dropBlock[T](
  blockId: BlockId,
  entry: MemoryEntry[T]): Unit
```

`dropBlock` 请求 [BlockEvictionHandler](#blockEvictionHandler) [从内存中删除该数据块](BlockEvictionHandler.md#dropFromMemory)。

如果其他任何存储中都已没有该数据块，`dropBlock` 会请求 [BlockInfoManager](#blockInfoManager) [移除该数据块的信息](BlockInfoManager.md#removeBlock)。

## <span id="blockInfoManager"> BlockInfoManager { #blockinfomanager }

[创建](#creating-instance) `MemoryStore` 时会传入一个 [BlockInfoManager](BlockInfoManager.md)。

请求 `MemoryStore` [驱逐数据块](#evictBlocksToFreeSpace)时，它会使用该 `BlockInfoManager`。

## 访问 MemoryStore { #accessing-memorystore }

其他 Spark 服务可以通过 [BlockManager.memoryStore](BlockManager.md#memoryStore) 获取 `MemoryStore`。

```scala
import org.apache.spark.SparkEnv
SparkEnv.get.blockManager.memoryStore
```

## <span id="getBytes"> 序列化后的数据块字节 { #serialized-block-bytes }

```scala
getBytes(
  blockId: BlockId): Option[ChunkedByteBuffer]
```

如果在注册表 [entries](#entries) 中找到某个数据块，`getBytes` 返回其 [SerializedMemoryEntry](#SerializedMemoryEntry) 的字节。

对于[存储级别](StorageLevel.md)要求以序列化形式存入内存的数据块，以下情况会使用 `getBytes`：

* 从 `BlockManager` 获取[本地 BlockManager 中某个数据块的序列化字节](BlockManager.md#doGetLocalBytes)，以及调用其 [getLocalValues](BlockManager.md#getLocalValues)、[maybeCacheDiskBytesInMemory](BlockManager.md#maybeCacheDiskBytesInMemory) 时

## <span id="getValues"> 拉取数据块中反序列化后的值 { #fetching-deserialized-block-values }

```scala
getValues(
  blockId: BlockId): Option[Iterator[_]]
```

如果注册表 [entries](#entries) 中有给定的数据块，`getValues` 返回其 [DeserializedMemoryEntry](#DeserializedMemoryEntry) 的值。

对于[存储级别](StorageLevel.md)要求以反序列化后的形式存入内存的数据块，以下情况会使用 `getValues`：

* 从 `BlockManager` 获取[本地 BlockManager 中某个数据块的序列化字节](BlockManager.md#doGetLocalBytes)，以及调用其 [getLocalValues](BlockManager.md#getLocalValues)、[maybeCacheDiskBytesInMemory](BlockManager.md#maybeCacheDiskBytesInMemory) 时

## <span id="putIteratorAsBytes"> putIteratorAsBytes { #putiteratorasbytes }

```scala
putIteratorAsBytes[T](
  blockId: BlockId,
  values: Iterator[T],
  classTag: ClassTag[T],
  memoryMode: MemoryMode): Either[PartiallySerializedBlock[T], Long]
```

`putIteratorAsBytes` 要求该[数据块尚未存储](#contains)。

`putIteratorAsBytes` 以给定的 [BlockId](BlockId.md)、这些值、`MemoryMode` 和一个新的 `SerializedValuesHolder` 为参数，执行 [putIterator](#putIterator)。

如果成功，`putIteratorAsBytes` 返回数据块的估计大小，否则返回一个 `PartiallySerializedBlock`。

---

如果[初始内存阈值](#unrollMemoryThreshold)过大，`putIteratorAsBytes` 会记录如下 WARN 日志：

```text
Initial memory threshold of [initialMemoryThreshold] is too large to be set as chunk size.
Chunk size has been capped to "MAX_ROUNDED_ARRAY_LENGTH"
```

---

以下情况会使用 `putIteratorAsBytes`：

* 针对 [StorageLevel](StorageLevel.md) 中启用了 [useMemory](StorageLevel.md#useMemory) 且采用[序列化](StorageLevel.md#deserialized)存储方式的数据块，调用 `BlockManager` 的 [doPutIterator](BlockManager.md#doPutIterator) 时

## <span id="putIteratorAsValues"> putIteratorAsValues { #putiteratorasvalues }

```scala
putIteratorAsValues[T](
  blockId: BlockId,
  values: Iterator[T],
  memoryMode: MemoryMode,
  classTag: ClassTag[T]): Either[PartiallyUnrolledIterator[T], Long]
```

`putIteratorAsValues` 以给定的 [BlockId](BlockId.md)、这些值、`MemoryMode` 和一个新的 `DeserializedValuesHolder` 为参数，执行 [putIterator](#putIterator)。

如果成功，`putIteratorAsValues` 返回数据块的估计大小，否则返回一个 `PartiallyUnrolledIterator`。

以下情况会使用 `putIteratorAsValues`：

* 调用 `BlockStoreUpdater` 的 [saveDeserializedValuesToMemoryStore](BlockStoreUpdater.md#saveDeserializedValuesToMemoryStore) 时
* 调用 `BlockManager` 的 [doPutIterator](BlockManager.md#doPutIterator) 和 [maybeCacheDiskValuesInMemory](BlockManager.md#maybeCacheDiskValuesInMemory) 时

## <span id="putIterator"> putIterator { #putiterator }

```scala
putIterator[T](
  blockId: BlockId,
  values: Iterator[T],
  classTag: ClassTag[T],
  memoryMode: MemoryMode,
  valuesHolder: ValuesHolder[T]): Either[Long, Long]
```

`putIterator` 以 `Right` 的形式返回数据块的估计大小，或以 `Left` 的形式返回 `unrollMemoryUsedByThisBlock`。

`putIterator` 要求该[数据块尚不在 MemoryStore 中](#contains)。

`putIterator` 以 [spark.storage.unrollMemoryThreshold](../configuration-properties.md#spark.storage.unrollMemoryThreshold) 作为初始内存阈值，执行 [reserveUnrollMemoryForThisTask](#reserveUnrollMemoryForThisTask)。

如果 `putIterator` 未能为展开（即在内存中计算数据块）预留内存，它会记录如下 WARN 日志：

```text
Failed to reserve initial memory threshold of [initialMemoryThreshold]
for computing block [blockId] in memory.
```

对于给定迭代器 `values` 中的每个值，`putIterator` 都调用 `ValuesHolder` 的 `storeValue`。`putIterator` 会定期检查内存用量是否可能已超过阈值，并在需要时执行 [reserveUnrollMemoryForThisTask](#reserveUnrollMemoryForThisTask)。

`putIterator` 通过 `getBuilder` 从 `ValuesHolder` 获取一个 `MemoryEntryBuilder`，再调用它的 `build` 构建 `MemoryEntry`。

`putIterator` 执行 [releaseUnrollMemoryForThisTask](#releaseUnrollMemoryForThisTask)。

`putIterator` 调用 [MemoryManager](#memoryManager) 的 [acquireStorageMemory](../memory/MemoryManager.md#acquireStorageMemory)，并把数据块存入注册表 [entries](#entries)。

最后，`putIterator` 会记录如下 INFO 日志：

```text
Block [blockId] stored as values in memory (estimated size [size], free [free])
```

---

如果 `putIterator` 没有足够的内存存储该数据块，它会执行 [logUnrollFailureMessage](#logUnrollFailureMessage)，并返回 `unrollMemoryUsedByThisBlock`。

---

以下情况会使用 `putIterator`：

* 调用 `MemoryStore` 的 [putIteratorAsValues](#putIteratorAsValues) 和 [putIteratorAsBytes](#putIteratorAsBytes) 时

### <span id="logUnrollFailureMessage"> logUnrollFailureMessage { #logunrollfailuremessage }

```scala
logUnrollFailureMessage(
  blockId: BlockId,
  finalVectorSize: Long): Unit
```

`logUnrollFailureMessage` 会记录如下 WARN 日志，并执行 [logMemoryUsage](#logMemoryUsage)。

```text
Not enough space to cache [blockId] in memory! (computed [size] so far)
```

### <span id="logMemoryUsage"> logMemoryUsage { #logmemoryusage }

```scala
logMemoryUsage(): Unit
```

`logMemoryUsage` 会记录如下 INFO 日志，其中包含 [blocksMemoryUsed](#blocksMemoryUsed)、[currentUnrollMemory](#currentUnrollMemory)、[numTasksUnrolling](#numTasksUnrolling)、[memoryUsed](#memoryUsed) 和 [maxMemory](#maxMemory)：

```text
Memory use = [blocksMemoryUsed] (blocks) + [currentUnrollMemory]
(scratch space shared across [numTasksUnrolling] tasks(s)) = [memoryUsed].
Storage limit = [maxMemory].
```

## <span id="putBytes"> 存储数据块 { #storing-block }

```scala
putBytes[T: ClassTag](
  blockId: BlockId,
  size: Long,
  memoryMode: MemoryMode,
  _bytes: () => ChunkedByteBuffer): Boolean
```

只有在内存充足且已将数据块（[BlockId](BlockId.md)）存入注册表 [entries](#entries) 后，`putBytes` 才返回 `true`。

---

`putBytes` 断言该数据块尚未[存储](#contains)。

`putBytes` 向 [MemoryManager](#memoryManager) 请求用于存储该数据块的[内存](../memory/MemoryManager.md#acquireStorageMemory)。成功后，它用 `_bytes` 和 `MemoryMode` 构建一个 [SerializedMemoryEntry](#SerializedMemoryEntry)，并把数据块添加到注册表 [entries](#entries) 中。

最后，`putBytes` 会记录如下 INFO 日志：

```text
Block [blockId] stored as bytes in memory (estimated size [size], free [size])
```

以下情况会使用 `putBytes`：

* 请求 `BlockStoreUpdater` [将序列化后的值保存到 MemoryStore](BlockStoreUpdater.md#saveSerializedValuesToMemoryStore)时
* 调用 `BlockManager` 的 [maybeCacheDiskBytesInMemory](BlockManager.md#maybeCacheDiskBytesInMemory) 时

## <span id="blocksMemoryUsed"> 用于缓存数据块的内存 { #memory-used-for-caching-blocks }

```scala
blocksMemoryUsed: Long
```

`blocksMemoryUsed` 等于[已用内存总量](#memoryUsed)*减去*[用于展开的内存](#currentUnrollMemory)。

调用 `MemoryStore` 的 [putBytes](#putBytes)、[putIterator](#putIterator)、[remove](#remove)、[evictBlocksToFreeSpace](#evictBlocksToFreeSpace) 和 [logMemoryUsage](#logMemoryUsage) 时，会使用 `blocksMemoryUsed` 记录日志。

## <span id="memoryUsed"> 已用存储内存总量 { #total-storage-memory-in-use }

```scala
memoryUsed: Long
```

`memoryUsed` 从 [MemoryManager](#memoryManager) 获取[已用存储内存总量](../memory/MemoryManager.md#storageMemoryUsed)。

以下情况会使用 `memoryUsed`：

* 从 `MemoryStore` 获取 [blocksMemoryUsed](#blocksMemoryUsed) 以及调用其 [logMemoryUsage](#logMemoryUsage) 时

## <span id="maxMemory"> 最大存储内存 { #maximum-storage-memory }

```scala
maxMemory: Long
```

`maxMemory` 是可用于存储的内存总量（以字节为单位），等于 [MemoryManager](#memoryManager) 的 [maxOnHeapStorageMemory](../memory/MemoryManager.md#maxOnHeapStorageMemory) 与 [maxOffHeapStorageMemory](../memory/MemoryManager.md#maxOffHeapStorageMemory) 之和。

!!! tip
    为 `MemoryStore` 启用 [INFO](#logging) 日志级别，即可在[创建](#creating-instance)时把 `maxMemory` 记录到日志中：

    ```text
    MemoryStore started with capacity [maxMemory] MB
    ```

以下情况会使用 `maxMemory`：

* 从 `MemoryStore` 获取 [blocksMemoryUsed](#blocksMemoryUsed) 以及调用其 [logMemoryUsage](#logMemoryUsage) 时

## <span id="remove"> 从内存中删除数据块 { #dropping-block-from-memory }

```scala
remove(
  blockId: BlockId): Boolean
```

如果 `remove` 在注册表 [entries](#entries) 中找到并成功移除给定的数据块（[BlockId](BlockId.md)），且已通过 [MemoryManager](#memoryManager) [释放相应的内存](../memory/MemoryManager.md#releaseStorageMemory)，`remove` 返回 `true`。

---

`remove` 从注册表 [entries](#entries) 中移除（_删除_）该数据块（[BlockId](BlockId.md)）。

如果找到并移除了该数据块，`remove` 会调用 [MemoryManager](#memoryManager) 的 [releaseStorageMemory](../memory/MemoryManager.md#releaseStorageMemory)，并记录如下 DEBUG 日志，其中包含 [maxMemory](#maxMemory) 和 [blocksMemoryUsed](#blocksMemoryUsed)：

```text
Block [blockId] of size [size] dropped from memory (free [memory])
```

以下情况会使用 `remove`：

* 调用 `BlockManager` 的 [dropFromMemory](BlockManager.md#dropFromMemory) 和 [removeBlockInternal](BlockManager.md#removeBlockInternal) 时

## <span id="releaseUnrollMemoryForThisTask"> 释放任务的展开内存 { #releasing-unroll-memory-for-task }

```scala
releaseUnrollMemoryForThisTask(
  memoryMode: MemoryMode,
  memory: Long = Long.MaxValue): Unit
```

`releaseUnrollMemoryForThisTask` 查找当前任务的任务尝试 ID。

`releaseUnrollMemoryForThisTask` 根据给定的 `MemoryMode`，使用 [onHeapUnrollMemoryMap](#onHeapUnrollMemoryMap) 或 [offHeapUnrollMemoryMap](#offHeapUnrollMemoryMap)。

仅当展开内存映射中包含该任务尝试 ID 时，`releaseUnrollMemoryForThisTask` 才会从展开内存映射中为该任务尝试登记的内存用量中扣除给定的内存量，并调用 [MemoryManager](#memoryManager) 的 [releaseUnrollMemory](../memory/MemoryManager.md#releaseUnrollMemory)。最后，如果该任务尝试的展开内存用量为 `0`，`releaseUnrollMemoryForThisTask` 会从展开内存映射中移除该任务尝试 ID 对应的条目。

以下情况会使用 `releaseUnrollMemoryForThisTask`：

* 调用 `Task` 的 [run](../scheduler/Task.md#run)，且任务即将结束时
* 调用 `MemoryStore` 的 [putIterator](#putIterator) 时
* 调用 `PartiallyUnrolledIterator` 的 `releaseUnrollMemory` 时
* 调用 `PartiallySerializedBlock` 的 `discard` 和 `finishWritingToStream` 时

## 日志 { #logging }

为 `org.apache.spark.storage.memory.MemoryStore` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.storage.memory.MemoryStore=ALL
```

参见[日志](../spark-logging.md)。

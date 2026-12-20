# BlockStoreUpdater { #blockstoreupdater }

`BlockStoreUpdater` 是[数据块存储更新器](#implementations)的[抽象](#contract)，这些更新器将字节数据[存为数据块](#save)，无论这些字节数据最初位于内存中还是磁盘上。

`BlockStoreUpdater` 是 [BlockManager](BlockManager.md) 的内部类。

## 契约 { #contract }

### <span id="blockData"> 数据块内容 { #block-data }

```scala
blockData(): BlockData
```

[BlockData](BlockData.md)

以下情况会使用：

* 调用 `BlockStoreUpdater` 的 [save](#save) 时
* 调用 `TempFileBasedBlockStoreUpdater` 的 [readToByteBuffer](TempFileBasedBlockStoreUpdater.md#readToByteBuffer) 时

### <span id="readToByteBuffer"> readToByteBuffer { #readtobytebuffer }

```scala
readToByteBuffer(): ChunkedByteBuffer
```

以下情况会使用：

* 调用 `BlockStoreUpdater` 的 [save](#save) 时

### <span id="saveToDiskStore"> 把数据块存储到磁盘 { #storing-block-to-disk }

```scala
saveToDiskStore(): Unit
```

以下情况会使用：

* 调用 `BlockStoreUpdater` 的 [save](#save) 时

## 实现 { #implementations }

* [ByteBufferBlockStoreUpdater](ByteBufferBlockStoreUpdater.md)
* [TempFileBasedBlockStoreUpdater](TempFileBasedBlockStoreUpdater.md)

## 创建实例 { #creating-instance }

创建 `BlockStoreUpdater` 需要以下参数：

* <span id="blockSize"> 数据块大小
* <span id="blockId"> [BlockId](BlockId.md)
* <span id="level"> [StorageLevel](StorageLevel.md)
* <span id="classTag"> Scala 的 `ClassTag`
* <span id="tellMaster"> `tellMaster` 标志
* <span id="keepReadLock"> `keepReadLock` 标志

??? note "抽象类"
    `BlockStoreUpdater` 是抽象类，不能直接创建。创建 BlockStoreUpdater 的[具体实现](#implementations)时，会间接创建它。

## <span id="save"> 把数据块保存到数据块存储 { #saving-block-to-block-store }

```scala
save(): Boolean
```

`save` 以 [putBody](#save-putBody) 函数为参数执行 [doPut](BlockManager.md#doPut)。

以下情况会使用 `save`：

* 调用 `BlockManager` 的 [putBlockDataAsStream](BlockManager.md#putBlockDataAsStream) 以及请求它[在本地存储数据块字节](BlockManager.md#putBytes)时

### <span id="save-putBody"> putBody 函数 { #putbody-function }

如果 [StorageLevel](#level) 的 [replication](StorageLevel.md#replication) 大于 `1`，`putBody` 函数会使用 `Future`（[Scala]({{ scala.api }}/scala/concurrent/Future.html)）在 [ExecutionContextExecutorService](BlockManager.md#futureExecutionContext) 提供的另一个线程上并发执行[复制](BlockManager.md#replicate)操作。

一般来说，如果 [StorageLevel](#level) 的 [useMemory](StorageLevel.md#useMemory) 要求使用内存，`putBody` 会先把数据块存入 [MemoryStore](BlockManager.md#memoryStore)。如果没有指定 [useMemory](StorageLevel.md#useMemory)，或者存入 `MemoryStore` 失败，`putBody` 会[保存到 DiskStore](#saveToDiskStore)。

!!! note
    即使 [useMemory](StorageLevel.md#useMemory) 和 [useDisk](StorageLevel.md#useDisk) 两个标志都开启（`true`），`putBody` 也只把数据块存入 `MemoryStore`。

    如果内存存储放不下该数据块，Spark 之后会把它转存到磁盘。

启用 [StorageLevel](#level) 的 [useMemory](StorageLevel.md#useMemory) 后，如果存储级别要求以[反序列化](StorageLevel.md#deserialized)后的形式存储，`putBody` 就执行 [saveDeserializedValuesToMemoryStore](#saveDeserializedValuesToMemoryStore)，否则执行 [saveSerializedValuesToMemoryStore](#saveSerializedValuesToMemoryStore)。

出现以下任一情况时，`putBody` 会[保存到 DiskStore](#saveToDiskStore)：

1. 存入内存失败，且设置了 [StorageLevel](#level) 的 [useDisk](StorageLevel.md#useDisk)
1. 没有设置 [StorageLevel](#level) 的 [useMemory](StorageLevel.md#useMemory)，但设置了 [useDisk](StorageLevel.md#useDisk)

`putBody` 执行 [getCurrentBlockStatus](BlockManager.md#getCurrentBlockStatus)，并[检查数据块是否位于内存存储或磁盘存储中](StorageLevel.md#isValid)。

最后，`putBody` 仅在给定的 [tellMaster](#tellMaster) 标志和 `BlockInfo` 的 [tellMaster](#tellMaster) 标志都已启用时才执行 [reportBlockStatus](BlockManager.md#reportBlockStatus)。随后，`putBody` 会执行 [addUpdatedBlockStatusToTaskMetrics](BlockManager.md#addUpdatedBlockStatusToTaskMetrics)。

`putBody` 会记录如下 DEBUG 日志：

```text
Put block [blockId] locally took [timeUsed] ms
```

---

如果尝试把数据块存入内存失败，且设置了 [useDisk](StorageLevel.md#useDisk)，`putBody` 会记录如下 WARN 日志：

```text
Persisting block [blockId] to disk instead.
```

## <span id="saveDeserializedValuesToMemoryStore"> 把反序列化后的值保存到 MemoryStore { #saving-deserialized-values-to-memorystore }

```scala
saveDeserializedValuesToMemoryStore(
  inputStream: InputStream): Boolean
```

`saveDeserializedValuesToMemoryStore`……FIXME

以下情况会使用 `saveDeserializedValuesToMemoryStore`：

* 请求 `BlockStoreUpdater` [保存数据块](#save)，且[存储级别](StorageLevel.md)要求在内存中以反序列化后的形式存储时

## <span id="saveSerializedValuesToMemoryStore"> 把序列化后的值保存到 MemoryStore { #saving-serialized-values-to-memorystore }

```scala
saveSerializedValuesToMemoryStore(
  bytes: ChunkedByteBuffer): Boolean
```

`saveSerializedValuesToMemoryStore`……FIXME

以下情况会使用 `saveSerializedValuesToMemoryStore`：

* 请求 `BlockStoreUpdater` [保存数据块](#save)，且[存储级别](StorageLevel.md)要求在内存中以序列化后的形式存储时

## 日志 { #logging }

`BlockStoreUpdater` 是抽象类，日志通过其[实现](#implementations)的 logger 配置。

# BlockEvictionHandler { #blockevictionhandler }

`BlockEvictionHandler` 是[数据块驱逐处理器](#implementations)的[抽象](#contract)，这些处理器可以[从内存中删除数据块](#dropFromMemory)。

## 契约 { #contract }

### <span id="dropFromMemory"> 从内存中删除数据块 { #dropping-block-from-memory }

```scala
dropFromMemory[T: ClassTag](
  blockId: BlockId,
  data: () => Either[Array[T], ChunkedByteBuffer]): StorageLevel
```

以下情况会使用：

* 请求 `MemoryStore` [驱逐数据块](MemoryStore.md#evictBlocksToFreeSpace)时

## 实现 { #implementations }

* [BlockManager](BlockManager.md)

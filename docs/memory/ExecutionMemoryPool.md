# ExecutionMemoryPool { #executionmemorypool }

`ExecutionMemoryPool` 是一种 [MemoryPool](MemoryPool.md)。

## 创建实例 { #creating-instance }

创建 `ExecutionMemoryPool` 需要以下参数：

* <span id="lock"> 锁对象
* <span id="memoryMode"> `MemoryMode`（`ON_HEAP` 或 `OFF_HEAP`）

以下情况会创建 `ExecutionMemoryPool`：

* 创建 `MemoryManager` 并初始化[堆内](MemoryManager.md#onHeapExecutionMemoryPool)和[堆外](MemoryManager.md#offHeapExecutionMemoryPool)执行内存池时

## <span id="acquireMemory"> 获取内存 { #acquiring-memory }

```scala
acquireMemory(
  numBytes: Long,
  taskAttemptId: Long,
  maybeGrowPool: Long => Unit = (additionalSpaceNeeded: Long) => (),
  computeMaxPoolSize: () => Long = () => poolSize): Long
```

`acquireMemory`……FIXME

以下情况会使用 `acquireMemory`：

* 请求 `UnifiedMemoryManager` [获取执行内存](UnifiedMemoryManager.md#acquireExecutionMemory)时

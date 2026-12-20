# MemoryPool { #memorypool }

`MemoryPool` 是[内存池](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### <span id="memoryUsed"> 已用内存大小 { #size-of-memory-used }

```scala
memoryUsed: Long
```

以下情况会使用：

* 从 `MemoryPool` 获取[空闲内存量](#memoryFree)以及调用它的 [decrementPoolSize](#decrementPoolSize) 时

## 实现 { #implementations }

* [ExecutionMemoryPool](ExecutionMemoryPool.md)
* [StorageMemoryPool](StorageMemoryPool.md)

## 创建实例 { #creating-instance }

创建 `MemoryPool` 需要以下参数：

* <span id="lock"> 锁对象

??? note "抽象类"
    `MemoryPool` 是抽象类，不能直接创建。创建 MemoryPool 的[具体实现](#implementations)时，会间接创建它。

## <span id="memoryFree"> 空闲内存 { #free-memory }

```scala
memoryFree
```

`memoryFree`……FIXME

以下情况会使用 `memoryFree`：

* 调用 `ExecutionMemoryPool` 的 [acquireMemory](ExecutionMemoryPool.md#acquireMemory) 时
* 调用 `StorageMemoryPool` 的 [acquireMemory](StorageMemoryPool.md#acquireMemory) 和 [freeSpaceToShrinkPool](StorageMemoryPool.md#freeSpaceToShrinkPool) 时
* 请求 `UnifiedMemoryManager` 获取[执行](UnifiedMemoryManager.md#acquireExecutionMemory)内存和[存储](UnifiedMemoryManager.md#acquireStorageMemory)内存时

## <span id="decrementPoolSize"> decrementPoolSize { #decrementpoolsize }

```scala
decrementPoolSize(
  delta: Long): Unit
```

`decrementPoolSize`……FIXME

以下情况会使用 `decrementPoolSize`：

* 调用 `UnifiedMemoryManager` 的 [acquireExecutionMemory](UnifiedMemoryManager.md#acquireExecutionMemory) 和 [acquireStorageMemory](UnifiedMemoryManager.md#acquireStorageMemory) 时

# MemoryAllocator { #memoryallocator }

`MemoryAllocator` 是[内存分配器](#implementations)的[抽象](#contract)，[TaskMemoryManager](TaskMemoryManager.md) 用它[分配](#allocate)和[释放](#free)内存。

`MemoryAllocator` 创建两种 [MemoryAllocator](#implementations) 实例，分别命名为 [HEAP](#HEAP) 和 [UNSAFE](#UNSAFE)。

[创建](MemoryManager.md#tungstenMemoryAllocator) `MemoryManager` 时，会根据 [MemoryMode](MemoryManager.md#tungstenMemoryMode) 选择要使用的 [MemoryAllocator](#implementations)。

## 契约 { #contract }

### <span id="allocate"> 分配连续的内存块 { #allocating-contiguous-block-of-memory }

```java
MemoryBlock allocate(
  long size)
```

以下情况会使用：

* 请求 `TaskMemoryManager` [分配内存页](TaskMemoryManager.md#allocatePage)时

### <span id="free"> 释放内存 { #releasing-memory }

```java
void free(
  MemoryBlock memory)
```

以下情况会使用：

* 请求 `TaskMemoryManager` [释放内存页](TaskMemoryManager.md#freePage)以及[清理所有已分配的内存](TaskMemoryManager.md#cleanUpAllAllocatedMemory)时

## 实现 { #implementations }

* <span id="HEAP"> HeapMemoryAllocator
* <span id="UNSAFE"> UnsafeMemoryAllocator

# TaskMemoryManager { #taskmemorymanager }

`TaskMemoryManager` 借助 [MemoryManager](#memoryManager) 管理分配给[单个任务](#taskAttemptId)的内存。

`TaskMemoryManager` 有以下假定：

1. <span id="PAGE_NUMBER_BITS"> 内存页寻址所需的位数为 `13`
1. <span id="OFFSET_BITS"> 用于编码页内偏移量的位数为 `51`，即 64 位减去 [13 位](#PAGE_NUMBER_BITS)
1. <span id="PAGE_TABLE_SIZE"> [页表](#pageTable)中的页数和[可分配](#allocatedPages)的页数均为 `8192`，即 `1 <<` [13](#PAGE_NUMBER_BITS)
1. <span id="MAXIMUM_PAGE_SIZE_BYTES"> 最大页大小为 `15GB`，即 `((1L << 31) - 1) * 8L`

## 创建实例 { #creating-instance }

创建 `TaskMemoryManager` 需要以下参数：

* [MemoryManager](#memoryManager)
* <span id="taskAttemptId"> 任务尝试 ID

以下情况会创建 `TaskMemoryManager`：

* 调用 `TaskRunner` 的 [run](../executor/TaskRunner.md#run) 时

![为任务创建 TaskMemoryManager](../images/memory/TaskMemoryManager.png)

## <span id="memoryManager"> MemoryManager { #memorymanager }

[创建](#creating-instance) `TaskMemoryManager` 时会传入一个 [MemoryManager](MemoryManager.md)。

执行以下操作时，`TaskMemoryManager` 会使用该 `MemoryManager`：

* [获取](#acquireExecutionMemory)、[释放](#releaseExecutionMemory)或[清理](#cleanUpAllAllocatedMemory)执行内存
* [报告内存使用情况](#showMemoryUsage)
* [pageSizeBytes](#pageSizeBytes)
* [为 Tungsten 消费者分配内存块](#allocatePage)
* [freePage](#freePage)
* [getMemoryConsumptionForThisTask](#getMemoryConsumptionForThisTask)

## <span id="pageTable"> 页表（MemoryBlock） { #page-table-memoryblocks }

`TaskMemoryManager` 使用一个 `MemoryBlock` 数组来模拟操作系统的页表。

页表使用 13 位对内存页进行寻址。

[allocatePage](#allocatePage) 将页“存入”页表，[freePage](#freePage) 将页从页表中“移除”。

所有页都在 [cleanUpAllAllocatedMemory](#cleanUpAllAllocatedMemory) 中释放，即 _移除_。

执行以下操作时，`TaskMemoryManager` 会使用页表：

* [getPage](#getPage)
* [getOffsetInPage](#getOffsetInPage)

## <span id="consumers"> 可溢写的内存消费者 { #spillable-memory-consumers }

```java
HashSet<MemoryConsumer> consumers
```

`TaskMemoryManager` 跟踪[可溢写的内存消费者](MemoryConsumer.md)。

请求 `TaskMemoryManager` [获取执行内存](#acquireExecutionMemory)时，它会注册一个新的内存消费者。

[清理所有已分配的内存](#cleanUpAllAllocatedMemory)时，`TaskMemoryManager` 会移除所有已注册的内存消费者，即 _清空_ 消费者集合。

请求 `TaskMemoryManager` [显示内存使用情况](#showMemoryUsage)时，会借助内存消费者报告内存使用情况。

## <span id="acquiredButNotUsed"> 已获取但未使用的内存 { #memory-acquired-but-not-used }

有些内存虽已[分配](#allocatePage)，但由于尝试使用时发生了 `OutOfMemoryError`，没有任何 [MemoryConsumer](#consumers) 能使用这些内存。`TaskMemoryManager` 会跟踪这部分内存的大小。

[清理所有已分配的内存](#cleanUpAllAllocatedMemory)时，`TaskMemoryManager` 会释放这些内存。

## <span id="allocatedPages"> 已分配的页 { #allocated-pages }

```java
BitSet allocatedPages
```

`TaskMemoryManager` 使用 `BitSet`（[Java]({{ java.api }}/java.base.java/util/BitSet.html)）跟踪[已分配的页](#allocatePage)。

其大小正好等于[页表](#pageTable)的条目数，即 [8192](#PAGE_TABLE_SIZE)。

## <span id="tungstenMemoryMode"><span id="getTungstenMemoryMode"> MemoryMode { #memorymode }

`TaskMemoryManager` 可以处于 `ON_HEAP` 或 `OFF_HEAP` 模式，这样做是为了避免堆外模式下的额外开销，同时希望 JIT 能高效处理分支。

[创建](#creating-instance) `TaskMemoryManager` 时，它得到的 `MemoryMode` 与给定 [MemoryManager](#memoryManager) 的 [MemoryMode](MemoryManager.md#tungstenMemoryMode) 一致。

`TaskMemoryManager` 在以下操作中检查内存模式是否与 `MemoryMode` 一致：

* [allocatePage](#allocatePage)
* [cleanUpAllAllocatedMemory](#cleanUpAllAllocatedMemory)

在 `OFF_HEAP` 模式下，`TaskMemoryManager` 在执行 [encodePageNumberAndOffset](#encodePageNumberAndOffset) 和 [getOffsetInPage](#getOffsetInPage) 时必须调整偏移量。

在 `OFF_HEAP` 模式下，`TaskMemoryManager` 不返回[页](#getPage)。

以下情况会使用 `MemoryMode`：

* [创建](../shuffle/ShuffleExternalSorter.md) `ShuffleExternalSorter` 时
* [创建](../BytesToBytesMap.md) `BytesToBytesMap` 时
* [创建](UnsafeExternalSorter.md) `UnsafeExternalSorter` 时
* 调用 `Spillable` 的 [spill](../shuffle/Spillable.md#spill) 时，仅限 `ON_HEAP` 模式

## <span id="acquireExecutionMemory"> 获取执行内存 { #acquiring-execution-memory }

```java
long acquireExecutionMemory(
  long required,
  MemoryConsumer consumer)
```

`acquireExecutionMemory` 从 [MemoryManager](#memoryManager) 为 [MemoryConsumer](MemoryConsumer.md) 分配最多 `required` 字节的执行内存。

如果一开始分配不到足够的内存，`acquireExecutionMemory` 会请求所有具有相同 [MemoryMode](MemoryConsumer.md#getMode) 的消费者进行[溢写](MemoryConsumer.md#spill)，包括本次申请内存的消费者自身。

`acquireExecutionMemory` 返回分配到的内存量。

以下情况会使用 `acquireExecutionMemory`：

* 请求 `MemoryConsumer` [获取执行内存](MemoryConsumer.md#acquireMemory)时
* 请求 `TaskMemoryManager` [分配页](#allocatePage)时

---

`acquireExecutionMemory` 以 `required` 字节数、[taskAttemptId](#taskAttemptId) 以及 [MemoryConsumer](MemoryConsumer.md) 的 [MemoryMode](MemoryConsumer.md#getMode) 为参数，请求 [MemoryManager](#memoryManager) [获取执行内存](MemoryManager.md#acquireExecutionMemory)。

最后，`acquireExecutionMemory` 注册该 `MemoryConsumer`，即把它添加到注册表 [consumers](#consumers) 中，并记录如下 DEBUG 日志：

```text
Task [taskAttemptId] acquired [got] for [consumer]
```

---

如果 `MemoryManager` 提供的内存少于 `required`，`acquireExecutionMemory` 会在注册表 [consumers](#consumers) 中找出 [MemoryMode](MemoryConsumer.md#getMode) 相同且[已用内存](MemoryConsumer.md#getUsed)不为零的 [MemoryConsumer](MemoryConsumer.md)，并按内存用量排序。然后逐个请求这些消费者[溢写](MemoryConsumer.md#spill)，直到获得足够的内存，或没有消费者能再通过溢写释放内存为止。

某个 `MemoryConsumer` 释放内存时，`acquireExecutionMemory` 会记录如下 DEBUG 日志：

```text
Task [taskAttemptId] released [released] from [c] for [consumer]
```

---

如果内存仍然不足，即少于 `required`，`acquireExecutionMemory` 会请求本次申请内存的 `MemoryConsumer` 自身进行[溢写](MemoryConsumer.md#spill)。

`acquireExecutionMemory` 会记录如下 DEBUG 日志：

```text
Task [taskAttemptId] released [released] from itself ([consumer])
```

## <span id="releaseExecutionMemory"> 释放执行内存 { #releasing-execution-memory }

```java
void releaseExecutionMemory(
  long size,
  MemoryConsumer consumer)
```

`releaseExecutionMemory` 会记录如下 DEBUG 日志：

```text
Task [taskAttemptId] release [size] from [consumer]
```

最后，`releaseExecutionMemory` 调用 [MemoryManager](#memoryManager) 的 [releaseExecutionMemory](MemoryManager.md#releaseExecutionMemory)。

以下情况会使用 `releaseExecutionMemory`：

* 请求 `MemoryConsumer` [释放内存](MemoryConsumer.md#freeMemory)时
* 调用 `TaskMemoryManager` 的 [allocatePage](#allocatePage) 和 [freePage](#freePage) 时

## 页大小 { #pageSizeBytes }

```java
long pageSizeBytes()
```

`pageSizeBytes` 从 [MemoryManager](#memoryManager) 获取[页大小](MemoryManager.md#pageSizeBytes)。

---

以下情况会使用 `pageSizeBytes`：

* [创建](MemoryConsumer.md#pageSize) `MemoryConsumer` 时
* [创建](../shuffle/ShuffleExternalSorter.md#pageSize)作为 `MemoryConsumer` 的 `ShuffleExternalSorter` 时

## <span id="showMemoryUsage"> 报告内存使用情况 { #reporting-memory-usage }

```java
void showMemoryUsage()
```

`showMemoryUsage` 会记录如下 INFO 日志（其中包含 [taskAttemptId](#taskAttemptId)）：

```text
Memory used in task [taskAttemptId]
```

`showMemoryUsage` 请求每个 [MemoryConsumer](#consumers) [报告已用内存](MemoryConsumer.md#getUsed)。对于内存用量不为零的消费者，`showMemoryUsage` 会记录如下 INFO 日志：

```text
Acquired by [consumer]: [memUsage]
```

`showMemoryUsage` 调用 [MemoryManager](#memoryManager) 的 [getExecutionMemoryUsageForTask](MemoryManager.md#getExecutionMemoryUsageForTask)，计算未计入任何特定消费者名下的内存量。

`showMemoryUsage` 会记录如下 INFO 日志：

```text
[memoryNotAccountedFor] bytes of memory were used by task [taskAttemptId] but are not associated with specific consumers
```

`showMemoryUsage` 从 [MemoryManager](#memoryManager) 获取 [executionMemoryUsed](MemoryManager.md#executionMemoryUsed) 和 [storageMemoryUsed](MemoryManager.md#storageMemoryUsed)，并记录如下 INFO 日志：

```text
[executionMemoryUsed] bytes of memory are used for execution and
[storageMemoryUsed] bytes of memory are used for storage
```

以下情况会使用 `showMemoryUsage`：

* 请求 `MemoryConsumer` [抛出 OutOfMemoryError](MemoryConsumer.md#throwOom)时

## <span id="cleanUpAllAllocatedMemory"> 清理所有已分配的内存 { #cleaning-up-all-allocated-memory }

```java
long cleanUpAllAllocatedMemory()
```

然后清空 `consumers` 集合。

`cleanUpAllAllocatedMemory` 在注册表 [consumers](#consumers) 中找出所有仍[占用内存](MemoryConsumer.md#getUsed)的已注册 [MemoryConsumer](MemoryConsumer.md)，并为每个这样的消费者记录如下 DEBUG 日志：

```text
unreleased [getUsed] memory from [consumer]
```

`cleanUpAllAllocatedMemory` 清空 [consumers](#consumers) 集合。

---

对于 [pageTable](#pageTable) 中的每个 `MemoryBlock`，`cleanUpAllAllocatedMemory` 会记录如下 DEBUG 日志：

```text
unreleased page: [page] in task [taskAttemptId]
```

`cleanUpAllAllocatedMemory` 把这些页标记为待释放（`FREED_IN_TMM_PAGE_NUMBER`），并从 [MemoryManager](#memoryManager) 获取 [tungstenMemoryAllocator](MemoryManager.md#tungstenMemoryAllocator)，请求它[释放该 MemoryBlock](MemoryAllocator.md#free)。

`cleanUpAllAllocatedMemory` 将页表 [pageTable](#pageTable) 中的所有条目设为 `null`，从而清空页表。

---

`cleanUpAllAllocatedMemory` 以 [acquiredButNotUsed](#acquiredButNotUsed) 和 [tungstenMemoryMode](#tungstenMemoryMode) 为参数，请求 [MemoryManager](#memoryManager) [释放未被任何消费者使用的执行内存](MemoryManager.md#releaseExecutionMemory)。

最后，`cleanUpAllAllocatedMemory` 请求 [MemoryManager](#memoryManager) [释放该任务的全部执行内存](MemoryManager.md#releaseAllExecutionMemoryForTask)。

---

以下情况会使用 `cleanUpAllAllocatedMemory`：

* 请求 `TaskRunner` [运行任务](../executor/TaskRunner.md#run)且任务已成功完成时

## <span id="allocatePage"> 分配内存页 { #allocating-memory-page }

```java
MemoryBlock allocatePage(
  long size,
  MemoryConsumer consumer)
```

`allocatePage` 分配一块满足以下条件的内存，即 _页_：

1. 页大小小于上限 [MAXIMUM_PAGE_SIZE_BYTES](#MAXIMUM_PAGE_SIZE_BYTES)
1. 供与 [TaskMemoryManager](#tungstenMemoryMode) 具有相同 [MemoryMode](MemoryConsumer.md#getMode) 的 [MemoryConsumer](MemoryConsumer.md) 使用

`allocatePage` 以 `size` 和 [MemoryConsumer](MemoryConsumer.md) 为参数调用 [acquireExecutionMemory](#acquireExecutionMemory)。如果这次分配最终得到的字节数不大于 `0`，`allocatePage` 会立即返回 `null`。

`allocatePage` 在 [allocatedPages](#allocatedPages) 中占用第一个值为 0 的位；如果整个页表都已占满，`allocatePage` 会抛出 `IllegalStateException`。

`allocatePage` 从 [MemoryManager](#memoryManager) 获取 [tungstenMemoryAllocator](MemoryManager.md#tungstenMemoryAllocator)，并请求它[分配已获取的内存](MemoryAllocator.md#allocate)。

`allocatePage` 把该页注册到 [pageTable](#pageTable) 中。

最后，`allocatePage` 会记录如下 TRACE 日志，并返回分配到的 `MemoryBlock`。

```text
Allocate page number [pageNumber] ([acquired] bytes)
```

### <span id="allocatePage-usage"> 使用场景 { #usage }

以下情况会使用 `allocatePage`：

* 请求 `MemoryConsumer` 分配[数组](MemoryConsumer.md#allocateArray)和[页](MemoryConsumer.md#allocatePage)时

### <span id="allocatePage-TooLargePageException"> TooLargePageException { #toolargepageexception }

如果大小超过 [MAXIMUM_PAGE_SIZE_BYTES](#MAXIMUM_PAGE_SIZE_BYTES)，`allocatePage` 会抛出 `TooLargePageException`。

### <span id="allocatePage-OutOfMemoryError"> OutOfMemoryError { #outofmemoryerror }

请求 [tungstenMemoryAllocator](MemoryManager.md#tungstenMemoryAllocator) [分配已获取的内存](MemoryAllocator.md#allocate)时，可能会抛出 `OutOfMemoryError`。如果出现这种情况，`allocatePage` 会记录如下 WARN 日志：

```text
Failed to allocate a page ([acquired] bytes), try again.
```

`allocatePage` 把已获取的内存计入 [acquiredButNotUsed](#acquiredButNotUsed)，并通过清除对应的位，从 [allocatedPages](#allocatedPages) 中移除该页。

最后，`allocatePage` 递归地再次尝试[分配页](#allocatePage)。

## <span id="freePage"> 释放内存页 { #releasing-memory-page }

```java
void freePage(
  MemoryBlock page,
  MemoryConsumer consumer)
```

`pageSizeBytes` 从 [MemoryManager](#memoryManager) 获取 [pageSizeBytes](MemoryManager.md#pageSizeBytes)。

以下情况会使用 `pageSizeBytes`：

* 调用 `MemoryConsumer` 的 [freePage](MemoryConsumer.md#freePage) 和 [throwOom](MemoryConsumer.md#throwOom) 时

## <span id="getPage"> 获取页 { #getting-page }

```java
Object getPage(
  long pagePlusOffsetAddress)
```

`getPage` 只处理 [tungstenMemoryMode](#tungstenMemoryMode) 为 `ON_HEAP` 模式的情况。

`getPage` 按给定地址在[页表](#pageTable)中查找页，并获取它的基对象。

以下情况会使用 `getPage`：

* 调用 `ShuffleExternalSorter` 的 [writeSortedFile](../shuffle/ShuffleExternalSorter.md#writeSortedFile) 时
* 调用 `Location`（属于 [BytesToBytesMap](../BytesToBytesMap.md)）的 `updateAddressesAndSizes` 时
* 调用 `SortComparator`（属于 [UnsafeInMemorySorter](UnsafeInMemorySorter.md)）的 `compare` 比较两个记录指针时
* 调用 `SortedIterator`（属于 [UnsafeInMemorySorter](UnsafeInMemorySorter.md)）的 `loadNext` 加载下一条记录时

## <span id="getOffsetInPage"> getOffsetInPage { #getoffsetinpage }

```java
long getOffsetInPage(
  long pagePlusOffsetAddress)
```

`getOffsetInPage` 返回与给定 `pagePlusOffsetAddress` 关联的偏移量，该地址由 `encodePageNumberAndOffset` 编码。

以下情况会使用 `getOffsetInPage`：

* 调用 `ShuffleExternalSorter` 的 [writeSortedFile](../shuffle/ShuffleExternalSorter.md#writeSortedFile) 时
* 调用 `Location`（属于 [BytesToBytesMap](../BytesToBytesMap.md)）的 `updateAddressesAndSizes` 时
* 调用 `SortComparator`（属于 [UnsafeInMemorySorter](UnsafeInMemorySorter.md)）的 `compare` 比较两个记录指针时
* 调用 `SortedIterator`（属于 [UnsafeInMemorySorter](UnsafeInMemorySorter.md)）的 `loadNext` 加载下一条记录时

## 日志 { #logging }

为 `org.apache.spark.memory.TaskMemoryManager` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.memory.TaskMemoryManager=ALL
```

参见[日志](../spark-logging.md)。

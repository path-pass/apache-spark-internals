# UnsafeExternalSorter { #unsafeexternalsorter }

`UnsafeExternalSorter` 是一种 [MemoryConsumer](MemoryConsumer.md)。

## 创建实例 { #creating-instance }

创建 `UnsafeExternalSorter` 需要以下参数：

* <span id="taskMemoryManager"> [TaskMemoryManager](TaskMemoryManager.md)
* <span id="blockManager"> [BlockManager](../storage/BlockManager.md)
* <span id="serializerManager"> [SerializerManager](../serializer/SerializerManager.md)
* <span id="taskContext"> [TaskContext](../scheduler/TaskContext.md)
* <span id="recordComparatorSupplier"> RecordComparator 的 Supplier
* <span id="prefixComparator"> `PrefixComparator`
* <span id="initialSize"> 初始大小
* <span id="pageSizeBytes"> 页大小（字节）
* <span id="numElementsForSpillThreshold"> numElementsForSpillThreshold
* <span id="existingInMemorySorter"> [UnsafeInMemorySorter](UnsafeInMemorySorter.md)
* <span id="canUseRadixSort"> `canUseRadixSort` 标志

以下情况会创建 `UnsafeExternalSorter`：

* 使用 `UnsafeExternalSorter` 工具执行 [createWithExistingInMemorySorter](#createWithExistingInMemorySorter) 和 [create](#create) 时

## <span id="createWithExistingInMemorySorter"> createWithExistingInMemorySorter { #createwithexistinginmemorysorter }

```java
UnsafeExternalSorter createWithExistingInMemorySorter(
  TaskMemoryManager taskMemoryManager,
  BlockManager blockManager,
  SerializerManager serializerManager,
  TaskContext taskContext,
  Supplier<RecordComparator> recordComparatorSupplier,
  PrefixComparator prefixComparator,
  int initialSize,
  long pageSizeBytes,
  int numElementsForSpillThreshold,
  UnsafeInMemorySorter inMemorySorter,
  long existingMemoryConsumption)
```

`createWithExistingInMemorySorter`……FIXME

以下情况会使用 `createWithExistingInMemorySorter`：

* 创建 `UnsafeKVExternalSorter` 时

## <span id="create"> create { #create }

```java
UnsafeExternalSorter create(
  TaskMemoryManager taskMemoryManager,
  BlockManager blockManager,
  SerializerManager serializerManager,
  TaskContext taskContext,
  Supplier<RecordComparator> recordComparatorSupplier,
  PrefixComparator prefixComparator,
  int initialSize,
  long pageSizeBytes,
  int numElementsForSpillThreshold,
  boolean canUseRadixSort)
```

`create` 创建一个新的 [UnsafeExternalSorter](#creating-instance)，此时传入的 [UnsafeInMemorySorter](#existingInMemorySorter) 参数为 `null`。

以下情况会使用 `create`：

* 创建 `UnsafeExternalRowSorter` 和 `UnsafeKVExternalSorter` 时

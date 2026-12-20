# UnsafeInMemorySorter { #unsafeinmemorysorter }

## 创建实例 { #creating-instance }

创建 `UnsafeInMemorySorter` 需要以下参数：

* <span id="consumer"> [MemoryConsumer](MemoryConsumer.md)
* <span id="memoryManager"> [TaskMemoryManager](TaskMemoryManager.md)
* <span id="recordComparator"> `RecordComparator`
* <span id="prefixComparator"> `PrefixComparator`
* <span id="array"><span id="initialSize"> Long 数组或数组的初始大小
* <span id="canUseRadixSort"> `canUseRadixSort` 标志

以下情况会创建 `UnsafeInMemorySorter`：

* [创建](UnsafeExternalSorter.md#inMemSorter) `UnsafeExternalSorter` 时
* 创建 `UnsafeKVExternalSorter` 时

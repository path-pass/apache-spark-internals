# ShuffleInMemorySorter

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

[ShuffleExternalSorter](ShuffleExternalSorter.md#inMemSorter) 借助 `ShuffleInMemorySorter`，使用[基数排序或 Tim 排序](#useRadixSort)[对键值记录的指针和分区 ID 进行排序](#getSortedIterator)。

![ShuffleInMemorySorter 与 ShuffleExternalSorter](../images/shuffle/ShuffleInMemorySorter.png)

## 创建实例 { #creating-instance }

创建 ShuffleInMemorySorter 需要以下参数：

* <span id="consumer"></span> [MemoryConsumer](../memory/MemoryConsumer.md)
* <span id="initialSize"></span> 初始大小
* <span id="useRadixSort"></span> useRadixSort 标志（表示使用[基数排序还是 Tim 排序算法](#getSortedIterator)）

ShuffleInMemorySorter 请求给定的 [MemoryConsumer](#consumer) 按[初始大小](#initialSize)[分配一个数组](../memory/MemoryConsumer.md)，作为[存放记录指针和分区 ID 的 Unsafe LongArray](#array)。

创建 ShuffleInMemorySorter 是为了供 [ShuffleExternalSorter](ShuffleExternalSorter.md#inMemSorter) 使用。

## 已排序记录的迭代器 { #getSortedIterator }

```java
ShuffleSorterIterator getSortedIterator()
```

getSortedIterator……FIXME

调用 ShuffleExternalSorter 的 [writeSortedFile](ShuffleExternalSorter.md#writeSortedFile) 时会使用 getSortedIterator。

## 重置 { #reset }

```java
void reset()
```

reset……FIXME

调用 ShuffleExternalSorter 的 [spill](ShuffleExternalSorter.md#spill) 时会使用 reset。

## numRecords 方法 { #numRecords }

```java
int numRecords()
```

numRecords……FIXME

调用 ShuffleExternalSorter 的 [spill](ShuffleExternalSorter.md#spill) 和 [insertRecord](ShuffleExternalSorter.md#insertRecord) 时会使用 numRecords。

## 计算可用容量 { #getUsableCapacity }

```java
int getUsableCapacity()
```

getUsableCapacity 计算可用容量，即 [LongArray](#array) 所用内存的一半或三分之二。

以下情况会使用 getUsableCapacity：

* 创建 ShuffleInMemorySorter 时
* [重置](#reset) ShuffleInMemorySorter 时
* 扩展 [LongArray](#array) 时（`expandPointerArray`）

## 日志 { #logging }

为 `org.apache.spark.shuffle.sort.ShuffleExternalSorter` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.shuffle.sort.ShuffleExternalSorter=ALL
```

参见[日志](../spark-logging.md)。

## 内部属性 { #internal-properties }

### 存放记录指针和分区 ID 的 Unsafe LongArray { #array }

ShuffleInMemorySorter 使用一个 LongArray。

### 可用容量 { #usableCapacity }

ShuffleInMemorySorter……FIXME

# ShuffleInMemorySorter

[ShuffleExternalSorter](ShuffleExternalSorter.md#inMemSorter) 借助 `ShuffleInMemorySorter`，使用<<useRadixSort, 基数排序或 Tim 排序>><<getSortedIterator, 对键值记录的指针和分区 ID 进行排序>>。

![ShuffleInMemorySorter 与 ShuffleExternalSorter](../images/shuffle/ShuffleInMemorySorter.png)

== [[creating-instance]] 创建实例

创建 ShuffleInMemorySorter 需要以下参数：

* [[consumer]] memory:MemoryConsumer.md[MemoryConsumer]
* [[initialSize]] 初始大小
* [[useRadixSort]] useRadixSort 标志（表示使用<<getSortedIterator, 基数排序还是 Tim 排序算法>>）

ShuffleInMemorySorter 请求给定的 <<consumer, MemoryConsumer>> 按<<initialSize, 初始大小>> memory:MemoryConsumer.md#allocateArray[分配一个数组]，作为<<array, 存放记录指针和分区 ID 的 Unsafe LongArray>>。

创建 ShuffleInMemorySorter 是为了供 shuffle:ShuffleExternalSorter.md#inMemSorter[ShuffleExternalSorter] 使用。

== [[getSortedIterator]] 已排序记录的迭代器

[source, java]
----
ShuffleSorterIterator getSortedIterator()
----

getSortedIterator……FIXME

调用 ShuffleExternalSorter 的 shuffle:ShuffleExternalSorter.md#writeSortedFile[writeSortedFile] 时会使用 getSortedIterator。

== [[reset]] 重置

[source, java]
----
void reset()
----

reset……FIXME

reset 用于……FIXME

== [[numRecords]] numRecords 方法

[source, java]
----
int numRecords()
----

numRecords……FIXME

numRecords 用于……FIXME

== [[getUsableCapacity]] 计算可用容量

[source, java]
----
int getUsableCapacity()
----

getUsableCapacity 计算可用容量，即 <<array, LongArray>> 所用内存的一半或三分之二。

getUsableCapacity 用于……FIXME

== [[logging]] 日志

为 `org.apache.spark.shuffle.sort.ShuffleExternalSorter` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

[source,plaintext]
----
log4j.logger.org.apache.spark.shuffle.sort.ShuffleExternalSorter=ALL
----

参见 spark-logging.md[日志]。

== [[internal-properties]] 内部属性

=== [[array]] 存放记录指针和分区 ID 的 Unsafe LongArray

ShuffleInMemorySorter 使用一个 LongArray。

=== [[usableCapacity]] 可用容量

ShuffleInMemorySorter……FIXME

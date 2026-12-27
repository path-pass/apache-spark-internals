# UnsafeSorterSpillWriter { #UnsafeSorterSpillWriter }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

*UnsafeSorterSpillWriter* 把一组记录写入磁盘上的溢写文件。写出的文件用 [UnsafeSorterSpillReader](UnsafeSorterSpillReader.md) 读取。

## 创建实例 { #creating-instance }

创建 `UnsafeSorterSpillWriter` 需要以下参数：

* <span id="blockManager"> [BlockManager](../storage/BlockManager.md)
* <span id="fileBufferSize"> 文件缓冲区的大小
* <span id="writeMetrics"> `ShuffleWriteMetrics`
* <span id="numRecordsToWrite"> 要写入的记录数

创建时，`UnsafeSorterSpillWriter` 会通过 [DiskBlockManager](../storage/DiskBlockManager.md) 创建一个临时的本地数据块，获取它的 [DiskBlockObjectWriter](../storage/DiskBlockObjectWriter.md)，并写入记录总数。

以下情况会创建 `UnsafeSorterSpillWriter`：

* [UnsafeExternalSorter](UnsafeExternalSorter.md) 把内存中的记录溢写到磁盘时，包括读取期间把尚未返回的记录溢写到磁盘（`SpillableIterator`）
* `UnsafeSorterBoundedSpillMerger` 把一组溢写文件合并为一个新的溢写文件时
* [BytesToBytesMap](../BytesToBytesMap.md) 的迭代器溢写到磁盘时

## 记录格式 { #file-format }

压缩和加密之前的数据布局如下：

```text
[记录数 (int)] [[长度 (int)] [键前缀 (long)] [数据 (bytes)] ...]
```

## 写入记录 { #write }

```java
void write(
  Object baseObject,
  long baseOffset,
  int recordLength,
  long keyPrefix) throws IOException
```

`write` 把一条记录的长度、键前缀和数据，经由写缓冲区写入文件。写缓冲区的大小由配置属性 `spark.shuffle.spill.diskWriteBufferSize`（默认值：1 MB）决定。

如果已经写入了 [numRecordsToWrite](#numRecordsToWrite) 条记录，再次调用 `write` 会抛出 `IllegalStateException`。

## 获取读取器 { #getReader }

```java
UnsafeSorterSpillReader getReader(
  SerializerManager serializerManager) throws IOException
```

`getReader` 为该溢写文件创建一个 [UnsafeSorterSpillReader](UnsafeSorterSpillReader.md)。

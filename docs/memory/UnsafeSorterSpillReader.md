# UnsafeSorterSpillReader

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

*UnsafeSorterSpillReader* 是一种 `UnsafeSorterIterator`，用于读取 [UnsafeSorterSpillWriter](UnsafeSorterSpillWriter.md) 写出的溢写文件。

## 创建实例 { #creating-instance }

创建 `UnsafeSorterSpillReader` 需要以下参数：

* <span id="serializerManager"> [SerializerManager](../serializer/SerializerManager.md)
* <span id="file"> 溢写文件（不能为空文件）
* <span id="blockId"> [BlockId](../storage/BlockId.md)

使用 [UnsafeSorterSpillWriter](UnsafeSorterSpillWriter.md#getReader) 的 `getReader` 时，会创建 `UnsafeSorterSpillReader`。

创建时，`UnsafeSorterSpillReader` 会打开文件并读出记录总数。如果在任务中创建，还会注册一个任务完成监听器，用来关闭文件。

## 配置属性 { #configuration-properties }

配置属性 | 默认值 | 说明
---------|--------|-----
`spark.unsafe.sorter.spill.reader.buffer.size` | 1 MB | 读取文件的缓冲区大小（最大 16 MB）
`spark.unsafe.sorter.spill.read.ahead.enabled` | `true` | 是否使用预读（`ReadAheadInputStream`）

## 读取下一条记录 { #loadNext }

```java
void loadNext() throws IOException
```

`loadNext` 是 `UnsafeSorterIterator` 抽象的一部分。

`loadNext` 先检查任务是否已被中断，再依次读取记录的长度、键前缀和数据。读完最后一条记录后，自动关闭文件。

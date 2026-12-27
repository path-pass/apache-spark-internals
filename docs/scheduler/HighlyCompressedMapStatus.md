# HighlyCompressedMapStatus { #highlycompressedmapstatus }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`HighlyCompressedMapStatus` 是一种 [MapStatus](MapStatus.md)，用于 reduce 分区很多的情况。为了节省空间，它不记录每个数据块的大小，只保存：

* 哪些数据块为空（位图）
* 超大数据块各自的大小
* 其余非空数据块的平均大小

## 创建实例 { #creating-instance }

创建 `HighlyCompressedMapStatus` 需要以下参数：

* <span id="loc"> [BlockManagerId](../storage/BlockManagerId.md)（map 输出所在的位置）
* <span id="numNonEmptyBlocks"> 非空数据块的数量
* <span id="emptyBlocks"> 标记空数据块的 `RoaringBitmap`
* <span id="avgSize"> 非空且非超大的数据块的平均大小
* <span id="hugeBlockSizes"> 超大数据块的大小（以 reduce 分区的编号为键，大小压缩为一个字节）
* <span id="_mapTaskId"> map 任务的 ID
* <span id="_checksumVal"> 校验和（默认：`0`）

创建 [MapStatus](MapStatus.md) 时，如果 reduce 分区数大于配置属性 `spark.shuffle.minNumPartitionsToHighlyCompress`（默认值：`2000`），就会创建 `HighlyCompressedMapStatus`；否则创建 [CompressedMapStatus](CompressedMapStatus.md)。

## 数据块大小 { #getSizeForBlock }

```scala
getSizeForBlock(
  reduceId: Int): Long
```

`getSizeForBlock` 是 [MapStatus](MapStatus.md#getSizeForBlock) 抽象的一部分。

`getSizeForBlock` 根据给定 reduce 分区对应的数据块，返回：

* 空数据块：`0`
* 超大数据块：各自的大小（解压后的估算值）
* 其他数据块：[平均大小](#avgSize)

## 超大数据块 { #huge-blocks }

大小达到阈值的数据块视为超大数据块。单独记录它们的大小，有助于避免拉取 shuffle 数据块时因低估大小而内存不足。

阈值由以下配置属性决定：

配置属性 | 默认值 | 说明
---------|--------|-----
`spark.shuffle.accurateBlockThreshold` | 100 MiB | 阈值的上限
`spark.shuffle.accurateBlockSkewedFactor` | `-1.0` | 大于 `0` 时启用倾斜检测：根据中位数的这个倍数计算阈值
`spark.shuffle.maxAccurateSkewedBlockNumber` | `100` | 启用倾斜检测时，用于限制因倾斜而单独记录的数据块数量（大小相同的数据块可能使实际数量超过该值）

默认不启用倾斜检测，阈值就是 `spark.shuffle.accurateBlockThreshold`。

启用倾斜检测时，阈值的计算方式如下（中位数的计算包括空数据块，且至少为 `1`）：

```text
N = min(maxAccurateSkewedBlockNumber, 数据块总数)
倾斜阈值 = max(中位数 × accurateBlockSkewedFactor, 第 N 大的数据块的大小)
阈值 = min(accurateBlockThreshold, 倾斜阈值)
```

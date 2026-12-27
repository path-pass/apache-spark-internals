# CompressedMapStatus { #compressedmapstatus }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`CompressedMapStatus` 是一种 [MapStatus](MapStatus.md)，它记录每个 shuffle 数据块的大小，每个大小压缩为一个字节。

## 创建实例 { #creating-instance }

创建 `CompressedMapStatus` 需要以下参数：

* <span id="loc"> [BlockManagerId](../storage/BlockManagerId.md)（map 输出所在的位置）
* <span id="compressedSizes"> 压缩后的数据块大小（以 reduce 分区的编号为下标）
* <span id="_mapTaskId"> map 任务的 ID
* <span id="_checksumVal"> 校验和（默认：`0`）

创建 [MapStatus](MapStatus.md) 时，如果 reduce 分区数不超过配置属性 `spark.shuffle.minNumPartitionsToHighlyCompress`（默认值：`2000`），就会创建 `CompressedMapStatus`；否则创建 [HighlyCompressedMapStatus](HighlyCompressedMapStatus.md)。

## 数据块大小 { #getSizeForBlock }

```scala
getSizeForBlock(
  reduceId: Int): Long
```

`getSizeForBlock` 是 [MapStatus](MapStatus.md#getSizeForBlock) 抽象的一部分。

`getSizeForBlock` 解压给定 reduce 分区对应的数据块大小。

### 压缩方式 { #compression }

大小以 `1.1` 为底取对数，向上取整后存为一个字节（`0` 和 `1` 保持不变，最大为 `255`）。这种方式最大可以表示约 35 GB，在此范围内误差不超过 10%；更大的数据块都按最大值表示。

因此，`getSizeForBlock` 返回的是估算值。大小为 `0` 的数据块始终保持为 `0`，非空的数据块始终大于 `0`。

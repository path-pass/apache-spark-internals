# Partition { #partition }

`Partition` 是 RDD [分区索引](#index)的[契约](#contract)。

!!! note

    尚未计算的分区称为 *缺失* 分区。

<span id="contract"></span>

<span id="index"></span>
`Partition` 由 *分区索引* 标识，分区索引是 RDD 中分区的唯一标识符。

```scala
index: Int
```

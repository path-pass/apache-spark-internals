# Partition { #partition }

`Partition` 是 RDD <<index, 分区索引>>的<<contract, 契约>>。

NOTE: 尚未计算的分区称为 *缺失* 分区。

[[contract]]
[[index]]
`Partition` 由 *分区索引* 标识，分区索引是 RDD 中分区的唯一标识符。

[source, scala]
----
index: Int
----

# 算子：转换操作与行动操作

RDD 有两类操作：[转换操作](spark-rdd-transformations.md)和[行动操作](spark-rdd-actions.md)。

!!! note

    算子也称为 *操作*。

## 陷阱：需要注意的事项

即使没有显式访问 RDD，也不能在闭包中引用它，因为闭包会被序列化并在各 executor 之间传递。

参见 https://issues.apache.org/jira/browse/SPARK-5063

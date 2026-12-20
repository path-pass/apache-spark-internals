# StoragePage { #storagepage }

`StoragePage` 是 [StorageTab](StorageTab.md) 的一个 [WebUIPage](WebUIPage.md)。

## 创建实例 { #creating-instance }

创建 `StoragePage` 需要以下参数：

* <span id="parent"> 父 [SparkUITab](SparkUITab.md)
* <span id="store"> [AppStatusStore](../status/AppStatusStore.md)

以下情况会创建 `StoragePage`：

* 创建 [StorageTab](StorageTab.md) 时

## <span id="render"> 渲染页面 { #rendering-page }

```scala
render(
  request: HttpServletRequest): Seq[Node]
```

`render` 是 [WebUIPage](WebUIPage.md#render) 抽象的一部分。

`render` 从 [AppStatusStore](#store) 获取 [RDD](../status/AppStatusStore.md#rddList) 和[流数据块](../status/AppStatusStore.md#streamBlocksList)，用它们渲染 `Storage` 页面。

## <span id="rddHeader"> RDD 表格的表头 { #rdd-tables-headers }

`StoragePage` 为 RDD 表格使用以下表头和提示文字。

表头   | 提示文字
---------|----------
 ID |
 RDD Name | 已持久化 RDD 的名称
 Storage Level | StorageLevel 显示已持久化 RDD 的存储位置、格式（序列化或反序列化）和副本数
 Cached Partitions | 已缓存的分区数
 Fraction Cached | 已缓存分区占总分区的比例
 Size in Memory | 内存中分区的总大小
 Size on Disk | 磁盘上分区的总大小

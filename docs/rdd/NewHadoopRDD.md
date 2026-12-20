# NewHadoopRDD { #NewHadoopRDD }

`NewHadoopRDD` 是一种键为 `K`、值为 `V` 的 [RDD](index.md)。

以下情况会[创建 `NewHadoopRDD`](#creating-instance)：

* `SparkContext.newAPIHadoopFile`
* `SparkContext.newAPIHadoopRDD`
* （间接）`SparkContext.binaryFiles`
* （间接）`SparkContext.wholeTextFiles`

!!! note

    `NewHadoopRDD` 是 `BinaryFileRDD` 和 `WholeTextFileRDD` 的基类。

## `getPreferredLocations` 方法 { #getPreferredLocations }

!!! caution

    FIXME

## 创建 NewHadoopRDD 实例 { #creating-instance }

创建 `NewHadoopRDD` 需要以下参数：

* <span id="sc"></span> [SparkContext](../SparkContext.md)
* <span id="inputFormatClass"></span> HDFS 的 `InputFormat[K, V]`
* <span id="keyClass"></span> `K` 的类名
* <span id="valueClass"></span> `V` 的类名
* <span id="_conf"></span> 标记为 transient 的 HDFS `Configuration`

`NewHadoopRDD` 会初始化内部注册表和计数器。

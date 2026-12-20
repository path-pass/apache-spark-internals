== [[NewHadoopRDD]] NewHadoopRDD

`NewHadoopRDD` 是一种键为 `K`、值为 `V` 的 rdd:index.md[RDD]。

以下情况会<<creating-instance, 创建 `NewHadoopRDD`>>：

* `SparkContext.newAPIHadoopFile`
* `SparkContext.newAPIHadoopRDD`
* （间接）`SparkContext.binaryFiles`
* （间接）`SparkContext.wholeTextFiles`

NOTE: `NewHadoopRDD` 是 `BinaryFileRDD` 和 `WholeTextFileRDD` 的基类。

=== [[getPreferredLocations]] `getPreferredLocations` 方法

CAUTION: FIXME

=== [[creating-instance]] 创建 NewHadoopRDD 实例

创建 `NewHadoopRDD` 需要以下参数：

* [[sc]] SparkContext.md[]
* [[inputFormatClass]] HDFS 的 `InputFormat[K, V]`
* [[keyClass]] `K` 的类名
* [[valueClass]] `V` 的类名
* [[_conf]] 标记为 transient 的 HDFS `Configuration`

`NewHadoopRDD` 会初始化<<internal-registries, 内部注册表和计数器>>。

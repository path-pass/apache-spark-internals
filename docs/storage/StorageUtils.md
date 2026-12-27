# StorageUtils { #storageutils }

## <span id="externalShuffleServicePort"> 外部 Shuffle 服务的端口 { #port-of-external-shuffle-service }

```scala
externalShuffleServicePort(
  conf: SparkConf): Int
```

!!! note "中文版补充"

    英文原版此处为空（FIXME）。下面一段说明由中文版根据 Spark 4.2.0 源码补写。

`externalShuffleServicePort` 返回外部 shuffle 服务的端口，即 `spark.shuffle.service.port` 的值，依次从以下位置查找：

1. [SparkConf](../SparkConf.md)
2. YARN 的配置（仅当 master 为 `yarn` 时）
3. 默认值 `7337`

如果得到的端口为 `0`，则直接读取 [SparkConf](../SparkConf.md) 中的 `spark.shuffle.service.port`（不使用默认值）。这用于测试：YARN 配置中的端口设为 `0`，由 YARN 选择空闲端口，再通过 `SparkConf` 把实际端口告诉 Spark 应用程序。

以下情况会使用 `externalShuffleServicePort`：

* [创建](BlockManager.md#externalShuffleServicePort) `BlockManager` 时
* [创建](BlockManagerMasterEndpoint.md) `BlockManagerMasterEndpoint` 时

# StorageUtils { #storageutils }

## <span id="externalShuffleServicePort"> 外部 Shuffle 服务的端口 { #port-of-external-shuffle-service }

```scala
externalShuffleServicePort(
  conf: SparkConf): Int
```

`externalShuffleServicePort`……FIXME

以下情况会使用 `externalShuffleServicePort`：

* [创建](BlockManager.md#externalShuffleServicePort) `BlockManager` 时
* [创建](BlockManagerMasterEndpoint.md#externalShuffleServicePort) `BlockManagerMasterEndpoint` 时

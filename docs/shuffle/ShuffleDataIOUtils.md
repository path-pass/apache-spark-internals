# ShuffleDataIOUtils { #shuffledataioutils }

## <span id="loadShuffleDataIO"> 加载 ShuffleDataIO { #loading-shuffledataio }

```scala
loadShuffleDataIO(
  conf: SparkConf): ShuffleDataIO
```

`loadShuffleDataIO` 根据配置属性 [spark.shuffle.sort.io.plugin.class](../configuration-properties.md#spark.shuffle.sort.io.plugin.class) 加载 [ShuffleDataIO](ShuffleDataIO.md)。

以下情况会使用 `loadShuffleDataIO`：

* [创建](../SparkContext.md#shuffleDriverComponents) `SparkContext` 时
* 使用 `SortShuffleManager` 工具执行 [loadShuffleExecutorComponents](SortShuffleManager.md#loadShuffleExecutorComponents) 时

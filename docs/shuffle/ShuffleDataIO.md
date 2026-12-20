# ShuffleDataIO { #shuffledataio }

`ShuffleDataIO` 是对可插拔的[临时 shuffle 数据块存储插件](#implementations)的[抽象](#contract)，这些插件可以把 shuffle 数据块存储到任意存储后端。

## 契约 { #contract }

### <span id="driver"> ShuffleDriverComponents { #shuffledrivercomponents }

```java
ShuffleDriverComponents driver()
```

以下情况会使用：

* [创建](../SparkContext.md#shuffleDriverComponents) `SparkContext` 时

### <span id="executor"> ShuffleExecutorComponents { #shuffleexecutorcomponents }

```java
ShuffleExecutorComponents executor()
```

以下情况会使用：

* 使用 `SortShuffleManager` 工具[加载 ShuffleExecutorComponents](SortShuffleManager.md#loadShuffleExecutorComponents) 时

## 实现 { #implementations }

* [LocalDiskShuffleDataIO](LocalDiskShuffleDataIO.md)

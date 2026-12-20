# LocalDiskShuffleDataIO { #localdiskshuffledataio }

`LocalDiskShuffleDataIO` 是一种 [ShuffleDataIO](ShuffleDataIO.md)。

## <span id="executor"> ShuffleExecutorComponents { #shuffleexecutorcomponents }

```java
ShuffleExecutorComponents executor()
```

`executor` 是 [ShuffleDataIO](ShuffleDataIO.md#executor) 抽象的一部分。

`executor` 创建一个新的 [LocalDiskShuffleExecutorComponents](LocalDiskShuffleExecutorComponents.md)。

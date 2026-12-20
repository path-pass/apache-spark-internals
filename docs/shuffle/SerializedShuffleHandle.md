# SerializedShuffleHandle { #serializedshufflehandle }

`SerializedShuffleHandle` 是一种 [BaseShuffleHandle](BaseShuffleHandle.md)，`SortShuffleManager` 在[注册 shuffle](SortShuffleManager.md#registerShuffle) 时，如果无法选用 [BypassMergeSortShuffleHandle](BypassMergeSortShuffleHandle.md)，且 [canUseSerializedShuffle](SortShuffleWriter.md#canUseSerializedShuffle) 返回 `true`，就会使用它。

`SerializedShuffleHandle` 指示 `SortShuffleManager` 在收到获取 [ShuffleWriter](SortShuffleManager.md#getWriter) 的请求时使用 [UnsafeShuffleWriter](UnsafeShuffleWriter.md)。

## 创建实例 { #creating-instance }

创建 `SerializedShuffleHandle` 需要以下参数：

* <span id="shuffleId"> Shuffle ID
* <span id="dependency"> [ShuffleDependency](../rdd/ShuffleDependency.md)

以下情况会创建 `SerializedShuffleHandle`：

* 从 `SortShuffleManager` 获取与该 [ShuffleDependency](#dependency) 对应的 [ShuffleHandle](SortShuffleManager.md#registerShuffle) 时

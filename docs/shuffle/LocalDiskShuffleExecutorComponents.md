# LocalDiskShuffleExecutorComponents { #localdiskshuffleexecutorcomponents }

`LocalDiskShuffleExecutorComponents` 是一种 [ShuffleExecutorComponents](ShuffleExecutorComponents.md)。

## 创建实例 { #creating-instance }

创建 `LocalDiskShuffleExecutorComponents` 需要以下参数：

* <span id="sparkConf"> [SparkConf](../SparkConf.md)

以下情况会创建 `LocalDiskShuffleExecutorComponents`：

* 从 `LocalDiskShuffleDataIO` 获取 [ShuffleExecutorComponents](LocalDiskShuffleDataIO.md#executor) 时

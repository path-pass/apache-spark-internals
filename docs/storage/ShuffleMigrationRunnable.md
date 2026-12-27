# ShuffleMigrationRunnable { #shufflemigrationrunnable }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`ShuffleMigrationRunnable` 是 [BlockManagerDecommissioner](BlockManagerDecommissioner.md) 的内部类，也是一个 `Runnable`（Java）。executor 下线（decommission）时，它负责把 shuffle 数据块迁移到某一个指定的 `BlockManager`。

## 创建实例 { #creating-instance }

创建 `ShuffleMigrationRunnable` 需要以下参数：

* <span id="peer"> 迁移目标的 [BlockManagerId](BlockManagerId.md)

`BlockManagerDecommissioner` 刷新可迁移的 shuffle 数据块时（`refreshMigratableShuffleBlocks`），为每个新发现的迁移目标创建一个 `ShuffleMigrationRunnable`，并提交到 shuffle 迁移线程池。

## keepRunning 标志 { #keepRunning }

`keepRunning` 表示是否继续向该[目标](#peer)迁移，初始值为 `true`。目标不再可用时，`BlockManagerDecommissioner` 会把它设为 `false`。

## 执行迁移 { #run }

```scala
run(): Unit
```

`run` 是 `Runnable`（Java）抽象的一部分。

只要 [keepRunning](#keepRunning) 为 `true`，`run` 就重复执行以下步骤：

1. 从共享队列 `shufflesToMigrate` 中取出一个待迁移的 shuffle 数据块。队列为空时，每隔 1 秒重试
2. 从 [MigratableResolver](../shuffle/MigratableResolver.md) 获取该数据块的各个组成部分。如果为空，视为数据块已被删除，直接跳过
3. 如果目标是[后备存储](FallbackStorage.md)，把数据块复制到后备存储；否则通过 [BlockTransferService](BlockTransferService.md) 逐个上传到目标（存储级别为 `DISK_ONLY`）

### 失败处理 { #failures }

情况 | 处理方式
-----|---------
重新获取的组成部分比迁移前少（视为数据块已被删除）| 跳过该数据块
设置了后备存储，且目标不是后备存储 | 把数据块复制到后备存储
目标自身也在下线 | 停止向该目标迁移；数据块重新入队，不计入失败次数
目标的 `ShuffleManager` 尚未初始化 | 继续向该目标迁移；数据块重新入队，计入失败次数
其他错误 | 停止向该目标迁移；数据块重新入队

上表按判断顺序排列，适用于复制或上传数据块时抛出的 `IOException` 和 `SparkException`；此时抛出的其他 `Exception` 按最后一行处理。

如果异常发生在其他步骤（例如获取数据块的组成部分，或在失败处理中复制到后备存储），迁移线程会停止，数据块不会重新入队。

同一个数据块的失败次数达到配置属性 `spark.storage.decommission.maxReplicationFailuresPerBlock`（默认值：`3`）后，放弃迁移该数据块。

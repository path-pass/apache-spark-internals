# ShuffleDriverComponents { #shuffledrivercomponents }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`ShuffleDriverComponents` 是对 driver 端 [shuffle 支持模块](#implementations)的[抽象](#contract)。

`ShuffleDriverComponents` 由 [ShuffleDataIO](ShuffleDataIO.md) 提供，在创建 [SparkContext](../SparkContext.md) 时加载。

## 契约 { #contract }

### initializeApplication { #initializeApplication }

```java
Map<String, String> initializeApplication()
```

为当前应用程序初始化该模块，例如向外部 shuffle 服务注册。返回初始化 executor 端组件所需的额外配置。

创建 `SparkContext` 时使用。返回的配置会加上 `ShuffleDataIOUtils` 定义的前缀，写入应用程序的 [SparkConf](../SparkConf.md)。

### cleanupApplication { #cleanupApplication }

```java
void cleanupApplication()
```

在 Spark 应用程序结束时清理 shuffle 状态。

[停止 SparkContext](../SparkContext.md) 时使用。

### registerShuffle { #registerShuffle }

```java
void registerShuffle(
  int shuffleId)
```

登记一个新的 shuffle。

默认：什么也不做

创建 [ShuffleDependency](../rdd/ShuffleDependency.md) 时使用。

### removeShuffle { #removeShuffle }

```java
void removeShuffle(
  int shuffleId,
  boolean blocking)
```

移除给定 shuffle 的数据。`blocking` 表示是否等待删除完成。

默认：什么也不做

以下情况会使用：

* [ContextCleaner](../core/ContextCleaner.md) 清理 shuffle 时
* SQL 查询执行结束，且 shuffle 清理模式为 `RemoveShuffleFiles` 时（`SQLExecution`）

### supportsReliableStorage { #supportsReliableStorage }

```java
boolean supportsReliableStorage()
```

表示 shuffle 数据是否存放在可靠存储中，即不随 executor 所在主机的生命周期消失（例如分布式文件系统或远程 shuffle 服务）。

默认：`false`

以下情况会使用：

* [DAGScheduler](../scheduler/DAGScheduler.md) 处理 executor 丢失、判断 shuffle 文件是否也已丢失时
* [TaskSetManager](../scheduler/TaskSetManager.md) 处理 executor 丢失、判断是否需要重新运行已完成的 `ShuffleMapTask` 时
* 创建 [ExecutorAllocationManager](../dynamic-allocation/ExecutorAllocationManager.md) 时。值为 `true` 时，动态分配不要求启用外部 shuffle 服务

## 实现 { #implementations }

* `LocalDiskShuffleDriverComponents`（由 [LocalDiskShuffleDataIO](LocalDiskShuffleDataIO.md) 和 Spark on Kubernetes 的 `KubernetesLocalDiskShuffleDataIO` 提供）

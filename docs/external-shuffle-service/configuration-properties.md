# 外部 Shuffle 服务的 Spark 配置属性 { #spark-configuration-properties-of-external-shuffle-service }

以下是[外部 Shuffle 服务](index.md)的配置属性。

## <span id="spark.shuffle.service.db.enabled"><span id="SHUFFLE_SERVICE_DB_ENABLED"> spark.shuffle.service.db.enabled { #sparkshuffleservicedbenabled }

[ExternalShuffleService](ExternalShuffleService.md) 是否使用数据库。注意，这只影响 standalone 模式。

默认值：`true`

以下情况会使用：

* 从 `ExternalShuffleService` 获取 [ExternalBlockHandler](ExternalShuffleService.md#newShuffleBlockHandler) 时
* 请求 `Worker`（[Spark Standalone]({{ book.spark_standalone }}/Worker)）处理 `WorkDirCleanup` 消息时

## <span id="spark.shuffle.service.enabled"><span id="SHUFFLE_SERVICE_ENABLED"> spark.shuffle.service.enabled { #sparkshuffleserviceenabled }

控制是否使用[外部 Shuffle 服务](ExternalShuffleService.md)

默认值：`false`

!!! note
    `LocalSparkCluster` 启动时会显式关闭这个属性。

以下情况会使用：

* 调用 `BlacklistTracker` 的 [updateBlacklistForFetchFailure](../scheduler/BlacklistTracker.md#updateBlacklistForFetchFailure) 时
* 创建 `ExecutorMonitor` 时
* 调用 `ExecutorAllocationManager` 的 [validateSettings](../dynamic-allocation/ExecutorAllocationManager.md#validateSettings) 时
* 使用 `SparkEnv` 工具[创建“基础” SparkEnv](../SparkEnv.md#create) 时
* [创建](ExternalShuffleService.md#enabled)和[启动](ExternalShuffleService.md#main) `ExternalShuffleService` 时
* 请求 `Worker`（Spark Standalone）处理 `WorkDirCleanup` 消息，或启动 `Worker` 时
* 调用 `ExecutorRunnable`（Spark on YARN）的 `startContainer` 时

## <span id="spark.shuffle.service.fetch.rdd.enabled"><span id="SHUFFLE_SERVICE_FETCH_RDD_ENABLED"> spark.shuffle.service.fetch.rdd.enabled { #sparkshuffleservicefetchrddenabled }

启用后，可以通过 [ExternalShuffleService](ExternalShuffleService.md) 拉取持久化到磁盘的 RDD 数据块。

同时启用此选项和[动态资源分配](../dynamic-allocation/index.md)时，经过 [spark.dynamicAllocation.executorIdleTimeout](../dynamic-allocation/configuration-properties.md#spark.dynamicAllocation.executorIdleTimeout) 指定的时长后，Spark 会将仅持有磁盘持久化数据块的 executor 视为空闲并将其释放。

默认值：`false`

以下情况会使用：

* [创建](ExternalShuffleBlockResolver.md#rddFetchEnabled) `ExternalShuffleBlockResolver` 时
* 使用 `SparkEnv` 工具[创建“基础” SparkEnv](../SparkEnv.md#create) 时
* [创建](../dynamic-allocation/ExecutorMonitor.md#fetchFromShuffleSvcEnabled) `ExecutorMonitor` 时

## <span id="spark.shuffle.service.port"><span id="SHUFFLE_SERVICE_PORT"> spark.shuffle.service.port { #sparkshuffleserviceport }

[外部 shuffle 服务](ExternalShuffleService.md)的端口

默认值：`7337`

以下情况会使用：

* [创建](ExternalShuffleService.md#port) `ExternalShuffleService` 时
* 从 `StorageUtils` 工具获取[外部 shuffle 服务的端口](../storage/StorageUtils.md#externalShuffleServicePort)时

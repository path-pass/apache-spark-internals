# Driver

*Spark driver*（_又称_ *应用程序的 driver 进程*）是为 Spark 应用程序托管 SparkContext.md[SparkContext] 的 JVM 进程。它是 Spark 应用程序中的主节点。

它是作业和任务执行的控制中心（借助 scheduler:DAGScheduler.md[DAGScheduler] 和 scheduler:TaskScheduler.md[Task Scheduler]）。它为运行环境托管 spark-webui.md[Web UI]。

.driver 及其服务
image::spark-driver.png[align="center"]

它把 Spark 应用程序拆分成任务，并调度这些任务到 executor 上运行。

任务调度器就驻留在 driver 中，由它在各 worker 上派生任务。

driver 负责协调 worker 以及任务的整体执行。

NOTE: spark-shell.md[Spark shell] 既是一个 Spark 应用程序，也是 driver。它会创建一个 `SparkContext`，并以 `sc` 的名字提供使用。

除了 shuffle:ShuffleManager.md[]、memory:MemoryManager.md[]、storage:BlockTransferService.md[]、[BroadcastManager](broadcast-variables/BroadcastManager.md) 这些通用服务之外，driver 还需要以下额外服务：

* 监听器总线（Listener Bus）
* rpc:index.md[]
* scheduler:MapOutputTrackerMaster.md[]，名称为 *MapOutputTracker*
* storage:BlockManagerMaster.md[]，名称为 *BlockManagerMaster*
* [MetricsSystem](metrics/MetricsSystem.md)，名称为 *driver*
* [OutputCommitCoordinator](OutputCommitCoordinator.md)

CAUTION: FIXME driver（以及之后 executor）的 RpcEnv 示意图。也许应该放在 RpcEnv 的笔记里？

* 工作的高层控制流
* 你的 Spark 应用程序与 Spark driver 的生命周期相同。
** driver 一旦终止，你的 Spark 应用程序也随之终止。
* 创建 `SparkContext`、`RDD`，并执行转换和行动
* 启动 scheduler:Task.md[任务]

<a id="driver-memory"></a>

=== [[driver-memory]] Driver 的内存

首先可以通过 spark-submit/index.md#command-line-options[spark-submit 的 `--driver-memory`] 命令行选项或 <<spark_driver_memory, spark.driver.memory>> 设置；如果前面都没有设置，则回退到 spark-submit/index.md#environment-variables[SPARK_DRIVER_MEMORY]。

NOTE: 在 spark-submit/index.md#verbose-mode[spark-submit 的 verbose 模式] 下，它会被打印到标准错误输出。

## Driver 的 CPU 核数 { #driver-cores }

首先可以通过 spark-submit/index.md#driver-cores[spark-submit 的 `--driver-cores`] 命令行选项设置（适用于 `cluster` 部署模式）。

NOTE: 在 `client` 部署模式下，driver 的内存就是运行 Spark 应用程序的那个 JVM 进程的内存。

NOTE: 在 spark-submit/index.md#verbose-mode[spark-submit 的 verbose 模式] 下，它会被打印到标准错误输出。

=== [[settings]] 设置

.Spark 属性
[cols="1,1,2",options="header",width="100%"]
|===
| Spark 属性 | 默认值 | 说明
| [[spark_driver_blockManager_port]] `spark.driver.blockManager.port` | storage:BlockManager.md#spark_blockManager_port[spark.blockManager.port] | driver 上 storage:BlockManager.md[BlockManager] 使用的端口。

更准确地说，`spark.driver.blockManager.port` 在 core:SparkEnv.md#NettyBlockTransferService[创建 `NettyBlockTransferService`] 时使用（此时正在为 driver 创建 `SparkEnv`）。

| [[spark_driver_memory]] `spark.driver.memory` | `1g` | driver 的内存大小（单位 MiB）。

参见 <<driver-memory, Driver 的内存>>。

| [[spark_driver_cores]] `spark.driver.cores` | `1` | `cluster` 部署模式下分配给 driver 的 CPU 核数。

NOTE: 当 yarn/spark-yarn-client.md#creating-instance[创建 Client] 时（仅限 cluster 模式下的 Spark on YARN），它会用 `spark.driver.cores` 设置 `ApplicationManager` 的核数。

参见 <<driver-cores, Driver 的 CPU 核数>>。

| [[spark_driver_extraLibraryPath]] `spark.driver.extraLibraryPath` | |

| [[spark_driver_extraJavaOptions]] `spark.driver.extraJavaOptions` | | driver 的额外 JVM 选项。

| [[spark.driver.appUIAddress]] spark.driver.appUIAddress

`spark.driver.appUIAddress` 仅用于 yarn/README.md[Spark on YARN]。当 yarn/spark-yarn-client-yarnclientschedulerbackend.md#start[YarnClientSchedulerBackend 启动] 以 yarn/spark-yarn-applicationmaster.md#runExecutorLauncher[运行 ExecutorLauncher]（并为 Spark 应用程序 yarn/spark-yarn-applicationmaster.md#registerAM[注册 ApplicationMaster]）时设置。

| [[spark_driver_libraryPath]] `spark.driver.libraryPath` | |

|===

## <span id="spark.driver.extraClassPath"> spark.driver.extraClassPath { #sparkdriverextraclasspath }

`spark.driver.extraClassPath` 系统属性用于设置在 `cluster` 部署模式下需要添加到 driver classpath 的额外条目（例如 jar 包和目录）。

[NOTE]
====
在 `client` 部署模式下，可以通过属性文件或命令行来设置 `spark.driver.extraClassPath`。

不要使用 SparkConf.md[SparkConf]，因为对 `client` 部署模式来说为时已晚——启动 Spark 应用程序的 JVM 此时已经建立好了。

关于其内部处理的底层细节，参见 spark-class.md#buildSparkSubmitCommand[`buildSparkSubmitCommand` 内部方法]。 { #refer-to-spark-classmdbuildsparksubmitcommandbuildsparksubmitcommand-internal-method-for-the-very-low-level-details-of-how-it-is-handled-internally }
====

`spark.driver.extraClassPath` 使用与操作系统相关的路径分隔符。

NOTE: 在命令行上使用 ``spark-submit`` 的 spark-submit/index.md#driver-class-path[`--driver-class-path` 命令行选项]，可以覆盖 spark-properties.md#spark-defaults-conf[Spark 属性文件] 中的 `spark.driver.extraClassPath`。

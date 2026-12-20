# Driver

*Spark driver*（_又称_ *应用程序的 driver 进程*）是为 Spark 应用程序托管 [SparkContext](SparkContext.md) 的 JVM 进程。它是 Spark 应用程序中的主节点。

它是作业和任务执行的控制中心（借助 [DAGScheduler](scheduler/DAGScheduler.md) 和 [Task Scheduler](scheduler/TaskScheduler.md)）。它为运行环境托管 [Web UI](webui/index.md)。

**driver 及其服务**

![](images/spark-driver.png)

它把 Spark 应用程序拆分成任务，并调度这些任务到 executor 上运行。

任务调度器就驻留在 driver 中，由它在各 worker 上派生任务。

driver 负责协调 worker 以及任务的整体执行。

!!! note

    [Spark shell](tools/spark-shell.md) 既是一个 Spark 应用程序，也是 driver。它会创建一个 `SparkContext`，并以 `sc` 的名字提供使用。

除了 [ShuffleManager](shuffle/ShuffleManager.md)、[MemoryManager](memory/MemoryManager.md)、[BlockTransferService](storage/BlockTransferService.md)、[BroadcastManager](broadcast-variables/BroadcastManager.md) 这些通用服务之外，driver 还需要以下额外服务：

* 监听器总线（Listener Bus）
* [RPC 系统](rpc/index.md)
* [MapOutputTrackerMaster](scheduler/MapOutputTrackerMaster.md)，名称为 *MapOutputTracker*
* [BlockManagerMaster](storage/BlockManagerMaster.md)，名称为 *BlockManagerMaster*
* [MetricsSystem](metrics/MetricsSystem.md)，名称为 *driver*
* [OutputCommitCoordinator](OutputCommitCoordinator.md)

!!! caution

    FIXME driver（以及之后 executor）的 RpcEnv 示意图。也许应该放在 RpcEnv 的笔记里？

* 工作的高层控制流
* 你的 Spark 应用程序与 Spark driver 的生命周期相同。
    * driver 一旦终止，你的 Spark 应用程序也随之终止。
* 创建 `SparkContext`、`RDD`，并执行转换和行动
* 启动[任务](scheduler/Task.md)

## Driver 的内存 { #driver-memory }

首先可以通过 [spark-submit 的 `--driver-memory`](tools/spark-submit/index.md) 命令行选项或 [spark.driver.memory](#spark_driver_memory) 设置；如果前面都没有设置，则回退到 [SPARK_DRIVER_MEMORY](tools/spark-submit/index.md)。

!!! note

    在 [spark-submit 的 verbose 模式](tools/spark-submit/index.md)下，它会被打印到标准错误输出。

## Driver 的 CPU 核数 { #driver-cores }

首先可以通过 [spark-submit 的 `--driver-cores`](tools/spark-submit/index.md#driver-cores) 命令行选项设置（适用于 `cluster` 部署模式）。

!!! note

    在 `client` 部署模式下，driver 的内存就是运行 Spark 应用程序的那个 JVM 进程的内存。

!!! note

    在 [spark-submit 的 verbose 模式](tools/spark-submit/index.md)下，它会被打印到标准错误输出。

## 设置 { #settings }

**Spark 属性**

<table markdown="1">
<tr markdown="1">
<th markdown="span">Spark 属性</th>
<th markdown="span">默认值</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark_driver_blockManager_port"></span> `spark.driver.blockManager.port`

</td>
<td markdown="block">

[spark.blockManager.port](storage/BlockManager.md)

</td>
<td markdown="block">

driver 上 [BlockManager](storage/BlockManager.md) 使用的端口。

更准确地说，`spark.driver.blockManager.port` 在[创建 `NettyBlockTransferService`](SparkEnv.md) 时使用（此时正在为 driver 创建 `SparkEnv`）。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark_driver_memory"></span> `spark.driver.memory`

</td>
<td markdown="block">

`1g`

</td>
<td markdown="block">

driver 的内存大小（单位 MiB）。

参见 [Driver 的内存](#driver-memory)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark_driver_cores"></span> `spark.driver.cores`

</td>
<td markdown="block">

`1`

</td>
<td markdown="block">

`cluster` 部署模式下分配给 driver 的 CPU 核数。

!!! note

    当创建 Client 时（仅限 cluster 模式下的 Spark on YARN），它会用 `spark.driver.cores` 设置 `ApplicationManager` 的核数。

参见 [Driver 的 CPU 核数](#driver-cores)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark_driver_extraLibraryPath"></span> `spark.driver.extraLibraryPath`

</td>
<td markdown="block">

</td>
<td markdown="block">

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark_driver_extraJavaOptions"></span> `spark.driver.extraJavaOptions`

</td>
<td markdown="block">

</td>
<td markdown="block">

driver 的额外 JVM 选项。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark.driver.appUIAddress"></span> `spark.driver.appUIAddress`

</td>
<td markdown="block">

</td>
<td markdown="block">

`spark.driver.appUIAddress` 仅用于 Spark on YARN。当 YarnClientSchedulerBackend 启动以运行 ExecutorLauncher（并为 Spark 应用程序注册 ApplicationMaster）时设置。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="spark_driver_libraryPath"></span> `spark.driver.libraryPath`

</td>
<td markdown="block">

</td>
<td markdown="block">

</td>
</tr>
</table>

## <span id="spark.driver.extraClassPath"> spark.driver.extraClassPath { #sparkdriverextraclasspath }

`spark.driver.extraClassPath` 系统属性用于设置在 `cluster` 部署模式下需要添加到 driver classpath 的额外条目（例如 jar 包和目录）。

!!! note

    在 `client` 部署模式下，可以通过属性文件或命令行来设置 `spark.driver.extraClassPath`。

    不要使用 [SparkConf](SparkConf.md)，因为对 `client` 部署模式来说为时已晚——启动 Spark 应用程序的 JVM 此时已经建立好了。

    关于其内部处理的底层细节，参见 [`buildSparkSubmitCommand` 内部方法](tools/spark-class.md)。

`spark.driver.extraClassPath` 使用与操作系统相关的路径分隔符。

!!! note

    在命令行上使用 ``spark-submit`` 的 [`--driver-class-path` 命令行选项](tools/spark-submit/index.md#driver-class-path)，可以覆盖 [Spark 属性文件](spark-properties.md#spark-defaults-conf)中的 `spark.driver.extraClassPath`。

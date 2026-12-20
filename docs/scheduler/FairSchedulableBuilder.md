# FairSchedulableBuilder { #fairschedulablebuilder }

`FairSchedulableBuilder` 是一种 <<spark-scheduler-SchedulableBuilder.md#, SchedulableBuilder>>，专为采用 *FAIR 调度模式* 的 scheduler:TaskSchedulerImpl.md[TaskSchedulerImpl] <<creating-instance, 创建>>。此时配置属性 configuration-properties.md#spark.scheduler.mode[spark.scheduler.mode] 的值为 `FAIR`。

[[creating-instance]]
创建 `FairSchedulableBuilder` 需要以下参数：

* [[rootPool]] <<spark-scheduler-Pool.md#, Schedulable 的根池>>
* [[conf]] SparkConf.md[]

<<creating-instance, 创建>>完成后，`TaskSchedulerImpl` 会请求 `FairSchedulableBuilder` <<buildPools, 构建池>>。

[[DEFAULT_SCHEDULER_FILE]]
`FairSchedulableBuilder` 使用<<allocations-file, 调度池配置文件>>中定义的池。该文件的路径由配置属性 configuration-properties.md#spark.scheduler.allocation.file[spark.scheduler.allocation.file] 指定。如果未设置该属性，则使用默认的 *fairscheduler.xml*，后者<<buildPools, 应位于 Spark 应用程序的类路径上>>。

TIP: 可以把 *conf/fairscheduler.xml.template* 作为<<allocations-file, 调度池配置文件>>的模板。

[[DEFAULT_POOL_NAME]]
`FairSchedulableBuilder` 始终确保存在名为 *default* 的池。如果<<allocations-file, 调度池配置文件>>中没有注册该池，`FairSchedulableBuilder` 会自行<<buildDefaultPool, 注册它>>。

[[FAIR_SCHEDULER_PROPERTIES]]
[[spark.scheduler.pool]]
调用 `FairSchedulableBuilder` 的 <<addTaskSetManager, addTaskSetManager>> 时，会将本地属性 *spark.scheduler.pool* 的值作为目标池的名称，默认值为 <<DEFAULT_POOL_NAME, default>>。

!!! note
    [SparkContext.setLocalProperty](../SparkContext.md#setLocalProperty) 允许按线程设置本地属性，把作业划分为逻辑分组。例如，可以让 `FairSchedulableBuilder` 使用 `spark.scheduler.pool` 属性，把来自不同线程的作业分组，并提交到 <<DEFAULT_POOL_NAME, default>> 池以外的调度池中执行。

[source, scala]
----
scala> :type sc
org.apache.spark.SparkContext

sc.setLocalProperty("spark.scheduler.pool", "production")

// whatever is executed afterwards is submitted to production pool
----

[[logging]]
[TIP]
====
为 `org.apache.spark.scheduler.FairSchedulableBuilder` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```
log4j.logger.org.apache.spark.scheduler.FairSchedulableBuilder=ALL
```

参见 <<spark-logging.md#, 日志>>。 { #refer-to }
====

=== [[allocations-file]] 调度池配置文件

*调度池配置文件* 是一个 XML 文件。

默认的 `conf/fairscheduler.xml.template` 内容如下：

[source, xml]
----
<?xml version="1.0"?>
<allocations>
  <pool name="production">
    <schedulingMode>FAIR</schedulingMode>
    <weight>1</weight>
    <minShare>2</minShare>
  </pool>
  <pool name="test">
    <schedulingMode>FIFO</schedulingMode>
    <weight>2</weight>
    <minShare>3</minShare>
  </pool>
</allocations>
----

TIP: 顶层元素名 `allocations` 可以是任意名称。Spark 并不强制要求使用 `allocations`，任何名称都可以。

=== [[buildPools]] 构建由 Schedulable 池组成的树 -- `buildPools` 方法

[source, scala]
----
buildPools(): Unit
----

NOTE: `buildPools` 是 <<spark-scheduler-SchedulableBuilder.md#buildPools, SchedulableBuilder 契约>>的一部分，用于构建 <<spark-scheduler-Pool.md#, Schedulable 池>>树。

`buildPools` 会在有配置文件时<<buildFairSchedulerPool, 根据该文件创建公平调度池>>，随后<<buildDefaultPool, 构建默认池>>。

如果能够读取配置属性 configuration-properties.md#spark.scheduler.allocation.file[spark.scheduler.allocation.file] 指定的配置文件，`buildPools` 会记录如下 INFO 日志：

```
Creating Fair Scheduler pools from [file]
```

如果没有通过配置属性 configuration-properties.md#spark.scheduler.allocation.file[spark.scheduler.allocation.file] 指定配置文件，而是使用<<DEFAULT_SCHEDULER_FILE, 默认配置文件>>，`buildPools` 会记录如下 INFO 日志：

```
Creating Fair Scheduler pools from default file: [DEFAULT_SCHEDULER_FILE]
```

如果配置属性 configuration-properties.md#spark.scheduler.allocation.file[spark.scheduler.allocation.file] 和<<DEFAULT_SCHEDULER_FILE, 默认配置文件>>都无法使用，`buildPools` 会记录如下 WARN 日志：

```
Fair Scheduler configuration file not found so jobs will be scheduled in FIFO order. To use fair scheduling, configure pools in [DEFAULT_SCHEDULER_FILE] or set spark.scheduler.allocation.file to a file that contains the configuration.
```

=== [[addTaskSetManager]] `addTaskSetManager` 方法

[source, scala]
----
addTaskSetManager(manager: Schedulable, properties: Properties): Unit
----

NOTE: `addTaskSetManager` 是 <<spark-scheduler-SchedulableBuilder.md#addTaskSetManager, SchedulableBuilder 契约>>的一部分，用于向 <<rootPool, rootPool>> 注册新的 <<spark-scheduler-Schedulable.md#, Schedulable>>

`addTaskSetManager` 按给定 `Properties` 中 <<FAIR_SCHEDULER_PROPERTIES, spark.scheduler.pool>> 属性的值查找池；如果未定义该属性，就使用 <<DEFAULT_POOL_NAME, default>> 池。

然后，`addTaskSetManager` 请求<<rootPool, 根池>><<spark-scheduler-Pool.md#getSchedulableByName, 按该名称查找 Schedulable>>。

如果没有找到，`addTaskSetManager` 会创建一个新的 <<spark-scheduler-Pool.md#, Pool>>，采用与 <<DEFAULT_POOL_NAME, default>> 池相同的<<buildDefaultPool, 默认配置>>，并请求 <<rootPool, Pool>> <<spark-scheduler-Pool.md#addSchedulable, 注册它>>。最后，`addTaskSetManager` 会记录如下 WARN 日志：

```
A job was submitted with scheduler pool [poolName], which has not been configured. This can happen when the file that pools are read from isn't set, or when that file doesn't contain [poolName]. Created [poolName] with default configuration (schedulingMode: [mode], minShare: [minShare], weight: [weight])
```

然后，`addTaskSetManager` 请求找到的或新建的池<<spark-scheduler-Pool.md#addSchedulable, 注册>>给定的 <<spark-scheduler-Schedulable.md#, Schedulable>>。

最后，`addTaskSetManager` 会记录如下 INFO 日志：

```
Added task set [name] tasks to pool [poolName]
```

=== [[buildDefaultPool]] 注册默认池 -- `buildDefaultPool` 方法

[source, scala]
----
buildDefaultPool(): Unit
----

`buildDefaultPool` 请求<<rootPool, 根池>><<getSchedulableByName, 查找默认池>>，即名为 <<DEFAULT_POOL_NAME, default>> 的池。

如果该池尚不存在，`buildDefaultPool` 会按以下设置创建一个 <<spark-scheduler-Pool.md#, Schedulable 池>>：

* 池名为 <<DEFAULT_POOL_NAME, default>>

* 调度模式为 `FIFO`

* 初始最小份额为 `0`

* 初始权重为 `1`

最后，`buildDefaultPool` 请求 <<rootPool, Pool>> <<spark-scheduler-Pool.md#addSchedulable, 注册该池>>，然后记录如下 INFO 日志：

```
Created default pool: [name], schedulingMode: [mode], minShare: [minShare], weight: [weight]
```

NOTE: 只有请求 `FairSchedulableBuilder` <<buildPools, 构建池>>时才会使用 `buildDefaultPool`。

=== [[buildFairSchedulerPool]] 根据 XML 调度池配置文件构建池 -- `buildFairSchedulerPool` 内部方法

[source, scala]
----
buildFairSchedulerPool(
  is: InputStream,
  fileName: String): Unit
----

`buildFairSchedulerPool` 首先从给定的 `InputStream` 加载 XML 文件。

对每个 *pool* 元素，`buildFairSchedulerPool` 按以下设置创建一个 <<spark-scheduler-Pool.md#, Schedulable 池>>：

* 池名取自 *name* 属性

* 调度模式取自 *schedulingMode* 元素，不区分大小写，默认为 `FIFO`

* 初始最小份额取自 *minShare* 元素，默认为 `0`

* 初始权重取自 *weight* 元素，默认为 `1`

最后，`buildFairSchedulerPool` 请求 <<rootPool, Pool>> <<spark-scheduler-Pool.md#addSchedulable, 注册该池>>，然后记录如下 INFO 日志：

```
Created pool: [name], schedulingMode: [mode], minShare: [minShare], weight: [weight]
```

NOTE: 只有请求 `FairSchedulableBuilder` <<buildPools, 构建池>>时才会使用 `buildFairSchedulerPool`。

# FairSchedulableBuilder { #fairschedulablebuilder }

`FairSchedulableBuilder` 是一种 [SchedulableBuilder](SchedulableBuilder.md)，专为采用 *FAIR 调度模式* 的 [TaskSchedulerImpl](TaskSchedulerImpl.md) [创建](#creating-instance)。此时配置属性 [spark.scheduler.mode](../configuration-properties.md) 的值为 `FAIR`。

<span id="creating-instance"></span>
创建 `FairSchedulableBuilder` 需要以下参数：

* <span id="rootPool"></span> [Schedulable 的根池](Pool.md)
* <span id="conf"></span> [SparkConf](../SparkConf.md)

[创建](#creating-instance)完成后，`TaskSchedulerImpl` 会请求 `FairSchedulableBuilder` [构建池](#buildPools)。

<span id="DEFAULT_SCHEDULER_FILE"></span>
`FairSchedulableBuilder` 使用[调度池配置文件](#allocations-file)中定义的池。该文件的路径由配置属性 [spark.scheduler.allocation.file](../configuration-properties.md) 指定。如果未设置该属性，则使用默认的 *fairscheduler.xml*，后者[应位于 Spark 应用程序的类路径上](#buildPools)。

!!! tip

    可以把 *conf/fairscheduler.xml.template* 作为[调度池配置文件](#allocations-file)的模板。

<span id="DEFAULT_POOL_NAME"></span>
`FairSchedulableBuilder` 始终确保存在名为 *default* 的池。如果[调度池配置文件](#allocations-file)中没有注册该池，`FairSchedulableBuilder` 会自行[注册它](#buildDefaultPool)。

<span id="FAIR_SCHEDULER_PROPERTIES"></span>

<span id="spark.scheduler.pool"></span>
调用 `FairSchedulableBuilder` 的 [addTaskSetManager](#addTaskSetManager) 时，会将本地属性 *spark.scheduler.pool* 的值作为目标池的名称，默认值为 [default](#DEFAULT_POOL_NAME)。

!!! note
    [SparkContext.setLocalProperty](../SparkContext.md#setLocalProperty) 允许按线程设置本地属性，把作业划分为逻辑分组。例如，可以让 `FairSchedulableBuilder` 使用 `spark.scheduler.pool` 属性，把来自不同线程的作业分组，并提交到 [default](#DEFAULT_POOL_NAME) 池以外的调度池中执行。

```scala
scala> :type sc
org.apache.spark.SparkContext

sc.setLocalProperty("spark.scheduler.pool", "production")

// whatever is executed afterwards is submitted to production pool
```

<span id="logging"></span>

!!! tip

    为 `org.apache.spark.scheduler.FairSchedulableBuilder` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

    在 `conf/log4j.properties` 中添加以下内容：

    ```
    log4j.logger.org.apache.spark.scheduler.FairSchedulableBuilder=ALL
    ```

    参见[日志](../spark-logging.md)。

## 调度池配置文件 { #allocations-file }

*调度池配置文件* 是一个 XML 文件。

默认的 `conf/fairscheduler.xml.template` 内容如下：

```xml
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
```

!!! tip

    顶层元素名 `allocations` 可以是任意名称。Spark 并不强制要求使用 `allocations`，任何名称都可以。

## 构建由 Schedulable 池组成的树 -- `buildPools` 方法 { #buildPools }

```scala
buildPools(): Unit
```

!!! note

    `buildPools` 是 [SchedulableBuilder 契约](SchedulableBuilder.md#buildPools)的一部分，用于构建 [Schedulable 池](Pool.md)树。

`buildPools` 会在有配置文件时[根据该文件创建公平调度池](#buildFairSchedulerPool)，随后[构建默认池](#buildDefaultPool)。

如果能够读取配置属性 [spark.scheduler.allocation.file](../configuration-properties.md) 指定的配置文件，`buildPools` 会记录如下 INFO 日志：

```
Creating Fair Scheduler pools from [file]
```

如果没有通过配置属性 [spark.scheduler.allocation.file](../configuration-properties.md) 指定配置文件，而是使用[默认配置文件](#DEFAULT_SCHEDULER_FILE)，`buildPools` 会记录如下 INFO 日志：

```
Creating Fair Scheduler pools from default file: [DEFAULT_SCHEDULER_FILE]
```

如果配置属性 [spark.scheduler.allocation.file](../configuration-properties.md) 和[默认配置文件](#DEFAULT_SCHEDULER_FILE)都无法使用，`buildPools` 会记录如下 WARN 日志：

```
Fair Scheduler configuration file not found so jobs will be scheduled in FIFO order. To use fair scheduling, configure pools in [DEFAULT_SCHEDULER_FILE] or set spark.scheduler.allocation.file to a file that contains the configuration.
```

## `addTaskSetManager` 方法 { #addTaskSetManager }

```scala
addTaskSetManager(manager: Schedulable, properties: Properties): Unit
```

!!! note

    `addTaskSetManager` 是 [SchedulableBuilder 契约](SchedulableBuilder.md#addTaskSetManager)的一部分，用于向 [rootPool](#rootPool) 注册新的 [Schedulable](Schedulable.md)

`addTaskSetManager` 按给定 `Properties` 中 [spark.scheduler.pool](#FAIR_SCHEDULER_PROPERTIES) 属性的值查找池；如果未定义该属性，就使用 [default](#DEFAULT_POOL_NAME) 池。

然后，`addTaskSetManager` 请求[根池](#rootPool)[按该名称查找 Schedulable](Pool.md#getSchedulableByName)。

如果没有找到，`addTaskSetManager` 会创建一个新的 [Pool](Pool.md)，采用与 [default](#DEFAULT_POOL_NAME) 池相同的[默认配置](#buildDefaultPool)，并请求 [Pool](#rootPool) [注册它](Pool.md#addSchedulable)。最后，`addTaskSetManager` 会记录如下 WARN 日志：

```
A job was submitted with scheduler pool [poolName], which has not been configured. This can happen when the file that pools are read from isn't set, or when that file doesn't contain [poolName]. Created [poolName] with default configuration (schedulingMode: [mode], minShare: [minShare], weight: [weight])
```

然后，`addTaskSetManager` 请求找到的或新建的池[注册](Pool.md#addSchedulable)给定的 [Schedulable](Schedulable.md)。

最后，`addTaskSetManager` 会记录如下 INFO 日志：

```
Added task set [name] tasks to pool [poolName]
```

## 注册默认池 -- `buildDefaultPool` 方法 { #buildDefaultPool }

```scala
buildDefaultPool(): Unit
```

`buildDefaultPool` 请求[根池](#rootPool)查找默认池，即名为 [default](#DEFAULT_POOL_NAME) 的池。

如果该池尚不存在，`buildDefaultPool` 会按以下设置创建一个 [Schedulable 池](Pool.md)：

* 池名为 [default](#DEFAULT_POOL_NAME)

* 调度模式为 `FIFO`

* 初始最小份额为 `0`

* 初始权重为 `1`

最后，`buildDefaultPool` 请求 [Pool](#rootPool) [注册该池](Pool.md#addSchedulable)，然后记录如下 INFO 日志：

```
Created default pool: [name], schedulingMode: [mode], minShare: [minShare], weight: [weight]
```

!!! note

    只有请求 `FairSchedulableBuilder` [构建池](#buildPools)时才会使用 `buildDefaultPool`。

## 根据 XML 调度池配置文件构建池 -- `buildFairSchedulerPool` 内部方法 { #buildFairSchedulerPool }

```scala
buildFairSchedulerPool(
  is: InputStream,
  fileName: String): Unit
```

`buildFairSchedulerPool` 首先从给定的 `InputStream` 加载 XML 文件。

对每个 *pool* 元素，`buildFairSchedulerPool` 按以下设置创建一个 [Schedulable 池](Pool.md)：

* 池名取自 *name* 属性

* 调度模式取自 *schedulingMode* 元素，不区分大小写，默认为 `FIFO`

* 初始最小份额取自 *minShare* 元素，默认为 `0`

* 初始权重取自 *weight* 元素，默认为 `1`

最后，`buildFairSchedulerPool` 请求 [Pool](#rootPool) [注册该池](Pool.md#addSchedulable)，然后记录如下 INFO 日志：

```
Created pool: [name], schedulingMode: [mode], minShare: [minShare], weight: [weight]
```

!!! note

    只有请求 `FairSchedulableBuilder` [构建池](#buildPools)时才会使用 `buildFairSchedulerPool`。

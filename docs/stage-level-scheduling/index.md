# 阶段级调度 { #stage-level-scheduling }

**阶段级调度** 使用 [ResourceProfile](ResourceProfile.md) 实现以下目标：

* Spark 开发者可以在阶段级别指定任务和 executor 的资源需求
* Spark（调度器）根据阶段级需求获取所需的资源和 executor，并按每个阶段的需求调度任务

!!! note "Apache Spark 3.1.1"
    阶段级调度是在 Apache Spark 3.1.1 中引入的（参见 [SPARK-27495](https://issues.apache.org/jira/browse/SPARK-27495)）

## 资源配置 { #resource-profiles }

资源配置由 [ResourceProfileManager](ResourceProfileManager.md) 管理。

[默认 ResourceProfile](ResourceProfileManager.md#defaultProfile) 的 ID 为 `0`。

**自定义资源配置** 是 ID 不为 `0` 的 [ResourceProfile](ResourceProfile.md)。
只有 YARN、Kubernetes 和 Spark Standalone 支持自定义资源配置。

`ResourceProfile` 通过 [withResources](../rdd/RDD.md#withResources) 算子与 `RDD` 关联。

## 资源请求 { #resource-requests }

### Executor { #executor }

executor 资源请求通过 `ResourceProfile` 的 [executorResources](ResourceProfile.md#executorResources) 指定。

executor 可以请求以下[内置资源](ResourceProfile.md#allSupportedExecutorResources)：

* `cores`
* `memory`
* `memoryOverhead`
* `pyspark.memory`
* `offHeap`

对于特定部署环境下的其他 executor 资源需求，可以定义[自定义 executor 资源](ResourceProfile.md#getCustomExecutorResources)。

### 任务 { #task }

[默认任务资源](ResourceProfile.md#getDefaultTaskResources)根据 [spark.task.cpus](../configuration-properties.md#spark.task.cpus) 和以 [spark.task.resource](ResourceUtils.md#addTaskResourceRequests) 为前缀的配置属性指定。

## SparkListenerResourceProfileAdded { #sparklistenerresourceprofileadded }

可以通过 [SparkListenerResourceProfileAdded](SparkListenerResourceProfileAdded.md) 监控 `ResourceProfile`。

## 动态分配 { #dynamic-allocation }

不支持 [Executor 动态分配](../dynamic-allocation/index.md)。

## 演示 { #demo }

### 描述分布式计算 { #describe-distributed-computation }

下面使用 [RDD API](../rdd/index.md) 描述如何对一个包含 10 条记录的数据集进行分布式计算。

```scala
val rdd = sc.range(0, 9)
```

### 描述所需资源 { #describe-required-resources }

!!! note "可选步骤"
    本演示假定在 `local` 部署模式下执行（该模式只支持[默认 ResourceProfile](#resource-profiles)），因此，只要尚未使用支持阶段级调度的集群管理器，就可以跳过这一步。

```scala
import org.apache.spark.resource.ResourceProfileBuilder
val rpb = new ResourceProfileBuilder
val rp1 = rpb.build()
```

```text
scala> println(rp1.toString)
Profile: id = 1, executor resources: , task resources:
```

### 配置默认 ResourceProfile { #configure-default-resourceprofile }

!!! note "FIXME"
    按照 [ResourceUtils](ResourceUtils.md#addTaskResourceRequests) 的说明，使用以 `spark.task.resource` 为前缀的属性。

### 把所需资源关联到分布式计算 { #associate-required-resources-to-distributed-computation }

```scala
rdd.withResources(rp1)
```

```text
scala> rdd.withResources(rp1)
org.apache.spark.SparkException: TaskResourceProfiles are only supported for Standalone cluster for now when dynamic allocation is disabled.
  at org.apache.spark.resource.ResourceProfileManager.isSupported(ResourceProfileManager.scala:71)
  at org.apache.spark.resource.ResourceProfileManager.addResourceProfile(ResourceProfileManager.scala:126)
  at org.apache.spark.rdd.RDD.withResources(RDD.scala:1802)
  ... 42 elided
```

??? note "SPARK-43912"
    该问题已提交至 JIRA，参见 [SPARK-43912 Incorrect SparkException for Stage-Level Scheduling in local mode](https://issues.apache.org/jira/browse/SPARK-43912)。

    在修复之前，请启用[动态分配](../dynamic-allocation/index.md)。

    ```shell
    $ ./bin/spark-shell -c spark.dynamicAllocation.enabled=true
    ```

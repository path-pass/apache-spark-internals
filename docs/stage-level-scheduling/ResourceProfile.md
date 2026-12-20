# ResourceProfile { #resourceprofile }

`ResourceProfile` 是一种资源配置，在[阶段级调度](index.md)中描述 [RDD](../rdd/RDD.md) 对 [executor](#executorResources) 和[任务](#taskResources)的资源需求。

可以使用 [RDD.withResources](../rdd/RDD.md#withResources) 方法把 `ResourceProfile` 与 `RDD` 关联。

可以使用 [RDD.getResourceProfile](#getResourceProfile) 方法获取 `RDD` 的 `ResourceProfile`。

## 创建实例 { #creating-instance }

创建 `ResourceProfile` 需要以下参数：

* <span id="executorResources"> executor 资源（`Map[String, ExecutorResourceRequest]`）
* <span id="taskResources"> 任务资源（`Map[String, TaskResourceRequest]`）

以下情况会（直接或通过 [getOrCreateDefaultProfile](#getOrCreateDefaultProfile)）创建 `ResourceProfile`：

* 请求 `DriverEndpoint` [处理 RetrieveSparkAppConfig 消息](../scheduler/DriverEndpoint.md#RetrieveSparkAppConfig)时
* 调用 `ResourceProfileBuilder` 工具的 [build](ResourceProfileBuilder.md#build) 时

## 内置 executor 资源 { #allSupportedExecutorResources }

在指定的 [executorResources](#executorResources) 中，`ResourceProfile` 将具有以下名称的资源定义为 **受支持的 executor 资源**：

* `cores`
* `memory`
* `memoryOverhead`
* `pyspark.memory`
* `offHeap`

其他所有 executor 资源（名称）都视为[自定义 executor 资源](#getCustomExecutorResources)。

## 自定义 executor 资源 { #getCustomExecutorResources }

```scala
getCustomExecutorResources(): Map[String, ExecutorResourceRequest]
```

`getCustomExecutorResources` 返回 [executor 资源](#executorResources)中除[受支持的 executor 资源](ResourceProfile.md#allSupportedExecutorResources)以外的所有资源。

---

以下情况会使用 `getCustomExecutorResources`：

* 调用 `ApplicationDescription` 的 `resourceReqsPerExecutor` 时
* 调用 `ApplicationInfo` 的 `createResourceDescForResourceProfile` 时
* 调用 `ResourceProfile` 的 [calculateTasksAndLimitingResource](#calculateTasksAndLimitingResource) 时
* 调用 `ResourceUtils` 的 [getOrDiscoverAllResourcesForResourceProfile](ResourceUtils.md#getOrDiscoverAllResourcesForResourceProfile)、[warnOnWastedResources](ResourceUtils.md#warnOnWastedResources) 时

## 限制性资源 { #limitingResource }

```scala
limitingResource(
  sparkConf: SparkConf): String
```

如果之前已经计算过，`limitingResource` 直接取 [_limitingResource](#_limitingResource)；否则执行 [calculateTasksAndLimitingResource](#calculateTasksAndLimitingResource)。

---

以下情况会使用 `limitingResource`：

* 请求 `ResourceProfileManager` [添加新的 ResourceProfile](ResourceProfileManager.md#addResourceProfile) 时（用于提前重新计算限制性资源）
* 调用 `ResourceUtils` 的 [warnOnWastedResources](ResourceUtils.md#warnOnWastedResources) 时（仅用于报告）

### _limitingResource { #_limitingResource }

```scala
_limitingResource: Option[String] = None
```

`ResourceProfile` 定义了变量 `_limitingResource`。如果存在限制性资源，则在执行 [calculateTasksAndLimitingResource](#calculateTasksAndLimitingResource) 时确定该变量的值。

`_limitingResource` 可以是以下之一：

* 一个“特殊”的空资源标识符（[TaskSchedulerImpl](../scheduler/TaskSchedulerImpl.md#calculateAvailableSlots) 中将其视为 `cpus`）
* 内置任务资源标识符 `cpus`
* 任意[自定义资源标识符](#getCustomExecutorResources)

## 默认资源配置 { #defaultProfile }

`ResourceProfile`（Scala 对象）定义了内部字段 `defaultProfile`，用于保存每个 JVM 实例的默认 [ResourceProfile](ResourceProfile.md)。

`defaultProfile` 一开始未定义（`None`），首次[请求](#getOrCreateDefaultProfile)默认资源配置时，才会为它赋予一个新的 `ResourceProfile` 实例。

可以通过 [getOrCreateDefaultProfile](#getOrCreateDefaultProfile) 访问 `defaultProfile`。

[clearDefaultProfile](#clearDefaultProfile) 会清除（_移除_）`defaultProfile`。

### getOrCreateDefaultProfile { #getOrCreateDefaultProfile }

```scala
getOrCreateDefaultProfile(
  conf: SparkConf): ResourceProfile
```

如果已经定义了[默认资源配置](#defaultProfile)，`getOrCreateDefaultProfile` 直接返回它；否则创建一个新的。

如果尚未定义，`getOrCreateDefaultProfile` 使用默认的[任务](#getDefaultTaskResources)和 [executor](#getDefaultExecutorResources) 资源描述创建一个 [ResourceProfile](#creating-instance)，并将其设为 [defaultProfile](#defaultProfile)。

`getOrCreateDefaultProfile` 会记录如下 INFO 日志：

```text
Default ResourceProfile created,
executor resources: [executorResources], task resources: [taskResources]
```

---

以下情况会使用 `getOrCreateDefaultProfile`：

* 调用 `TaskResourceProfile` 的 [getCustomExecutorResources](TaskResourceProfile.md#getCustomExecutorResources) 时
* 调用 `ResourceProfile` 的 [getDefaultProfileExecutorResources](#getDefaultProfileExecutorResources) 时
* [创建](ResourceProfileManager.md#defaultProfile) `ResourceProfileManager` 时
* 调用 `YarnAllocator`（Spark on YARN）的 `initDefaultProfile` 时

### 默认 executor 资源请求 { #getDefaultExecutorResources }

```scala
getDefaultExecutorResources(
  conf: SparkConf): Map[String, ExecutorResourceRequest]
```

`getDefaultExecutorResources` 按以下对应关系创建一个 [ExecutorResourceRequests](ExecutorResourceRequests.md)：

属性 | 配置属性
---------|----------
 [cores](ExecutorResourceRequests.md#cores)   | [spark.executor.cores](../configuration-properties.md#spark.executor.cores)
 [memory](ExecutorResourceRequests.md#memory) | [spark.executor.memory](../configuration-properties.md#spark.executor.memory)
 [memoryOverhead](ExecutorResourceRequests.md#memoryOverhead) | [spark.executor.memoryOverhead](../configuration-properties.md#spark.executor.memoryOverhead)
 [pysparkMemory](ExecutorResourceRequests.md#pysparkMemory)   | [spark.executor.pyspark.memory](../configuration-properties.md#spark.executor.pyspark.memory)
 [offHeapMemory](ExecutorResourceRequests.md#offHeapMemory)   | [spark.memory.offHeap.size](../Utils.md#executorOffHeapMemorySizeAsMb)

`getDefaultExecutorResources` 根据组件名 `spark.executor`，在给定的 [SparkConf](../SparkConf.md) 中为 [ExecutorResourceRequests](ExecutorResourceRequests.md#resource) [查找 executor 资源请求](ResourceUtils.md#parseAllResourceRequests)。

`getDefaultExecutorResources` 用这些 executor 资源请求初始化 [defaultProfileExecutorResources](#defaultProfileExecutorResources)。

最后，`getDefaultExecutorResources` 从 `ExecutorResourceRequests` 获取[全部资源请求](ExecutorResourceRequests.md#requests)

### 默认任务资源请求 { #getDefaultTaskResources }

```scala
getDefaultTaskResources(
  conf: SparkConf): Map[String, TaskResourceRequest]
```

`getDefaultTaskResources` 创建一个新的 [TaskResourceRequests](TaskResourceRequests.md)，其 [cpus](TaskResourceRequests.md#cpus) 取自配置属性 [spark.task.cpus](../configuration-properties.md#spark.task.cpus)。

`getDefaultTaskResources` [添加任务资源请求](ResourceUtils.md#addTaskResourceRequests)，这些请求是在给定的 [SparkConf](../SparkConf.md) 中通过以 `spark.task.resource` 为前缀的属性配置的。

最后，`getDefaultTaskResources` 从 `TaskResourceRequests` 获取 [requests](TaskResourceRequests.md#requests)。

## <span id="getResourcesForClusterManager"> getResourcesForClusterManager { #getresourcesforclustermanager }

```scala
getResourcesForClusterManager(
  rpId: Int,
  execResources: Map[String, ExecutorResourceRequest],
  overheadFactor: Double,
  conf: SparkConf,
  isPythonApp: Boolean,
  resourceMappings: Map[String, String]): ExecutorResourcesOrDefaults
```

`getResourcesForClusterManager` [获取 DefaultProfileExecutorResources](#getDefaultProfileExecutorResources)。

`getResourcesForClusterManager` 根据以下内容[计算内存开销](#calculateOverHeadMemory)：

* `DefaultProfileExecutorResources` 的 `memoryOverheadMiB` 和 `executorMemoryMiB`
* 给定的 `overheadFactor`

如果给定的资源配置 ID `rpId` 不是默认 ID（`0`），`getResourcesForClusterManager`……FIXME（_要“消化”的内容太多了_）

`getResourcesForClusterManager`……FIXME

最后，`getResourcesForClusterManager` 创建一个 `ExecutorResourcesOrDefaults`。

---

以下情况会使用 `getResourcesForClusterManager`：

* 创建 `BasicExecutorFeatureStep`（[Spark on Kubernetes]({{ book.spark_k8s }}/BasicExecutorFeatureStep#execResources)）时
* 调用 `YarnAllocator`（Spark on YARN）的 `createYarnResourceForResourceProfile` 时

## getDefaultProfileExecutorResources { #getDefaultProfileExecutorResources }

```scala
getDefaultProfileExecutorResources(
  conf: SparkConf): DefaultProfileExecutorResources
```

`getDefaultProfileExecutorResources`……FIXME

---

以下情况会使用 `getDefaultProfileExecutorResources`：

* 调用 `ResourceProfile` 的 [getResourcesForClusterManager](#getResourcesForClusterManager) 时
* 调用 `YarnAllocator`（Spark on YARN）的 `runAllocatedContainers` 时

## Serializable { #serializable }

`ResourceProfile` 实现了 Java 的 [Serializable]({{ java.api }}/java/io/Serializable.html) 接口。

## 日志 { #logging }

为 `org.apache.spark.resource.ResourceProfile` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.ResourceProfile.name = org.apache.spark.resource.ResourceProfile
logger.ResourceProfile.level = all
```

参见[日志](../spark-logging.md)。

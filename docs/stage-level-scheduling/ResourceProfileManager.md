# ResourceProfileManager { #resourceprofilemanager }

`ResourceProfileManager` 管理 [ResourceProfile](#resourceProfileIdToResourceProfile)。

## 创建实例 { #creating-instance }

创建 `ResourceProfileManager` 需要以下参数：

* <span id="sparkConf"> [SparkConf](../SparkConf.md)
* <span id="listenerBus"> [LiveListenerBus](../scheduler/LiveListenerBus.md)

以下情况会创建 `ResourceProfileManager`：

* [创建](../SparkContext.md#_resourceProfileManager) `SparkContext` 时

## 访问 ResourceProfileManager { #accessing-resourceprofilemanager }

其他 Spark 服务可以通过 [SparkContext](../SparkContext.md#ResourceProfileManager) 访问 `ResourceProfileManager`。

## 已注册的 ResourceProfile { #resourceProfileIdToResourceProfile }

```scala
resourceProfileIdToResourceProfile: HashMap[Int, ResourceProfile]
```

`ResourceProfileManager` 创建注册表 `resourceProfileIdToResourceProfile`，按 [ID](ResourceProfile.md#id) 保存 [ResourceProfile](ResourceProfile.md)。

执行 [addResourceProfile](#addResourceProfile) 时会添加新的 `ResourceProfile`。

通过 [resourceProfileFromId](#resourceProfileFromId) 解析（_查找_）`ResourceProfile`。

如果两个 `ResourceProfile` 指定了[相同的资源](ResourceProfile.md#resourcesEqual)，就可以将它们视为[等价](#getEquivalentProfile)。

以下情况会使用 `resourceProfileIdToResourceProfile`：

* [canBeScheduled](#canBeScheduled)

## 默认 ResourceProfile { #defaultProfile }

[创建](#creating-instance)时，`ResourceProfileManager` 会[获取或创建默认 ResourceProfile](ResourceProfile.md#getOrCreateDefaultProfile)，并立即[注册它](#addResourceProfile)。

默认资源配置可以通过 [defaultResourceProfile](#defaultResourceProfile) 访问。

### 访问默认 ResourceProfile { #defaultResourceProfile }

```scala
defaultResourceProfile: ResourceProfile
```

`defaultResourceProfile` 返回[默认 ResourceProfile](#defaultProfile)。

---

以下情况会使用 `defaultResourceProfile`：

* [创建](../dynamic-allocation/ExecutorAllocationManager.md#defaultProfileId) `ExecutorAllocationManager` 时
* 调用 `SparkContext` 的 [requestTotalExecutors](../SparkContext.md#requestTotalExecutors) 和 [createTaskScheduler](../SparkContext.md#createTaskScheduler) 时
* 调用 `DAGScheduler` 的 [mergeResourceProfilesForStage](../scheduler/DAGScheduler.md#mergeResourceProfilesForStage) 时
* 调用 `CoarseGrainedSchedulerBackend` 的 [requestExecutors](../scheduler/CoarseGrainedSchedulerBackend.md#requestExecutors) 时
* 创建 `StandaloneSchedulerBackend`（[Spark Standalone]({{ book.spark_standalone }}/StandaloneSchedulerBackend)）时
* 创建 `KubernetesClusterSchedulerBackend`（[Spark on Kubernetes]({{ book.spark_k8s}}/KubernetesClusterSchedulerBackend)）时
* 创建 `MesosCoarseGrainedSchedulerBackend`（Spark on Mesos）时

## 注册 ResourceProfile { #addResourceProfile }

```scala
addResourceProfile(
  rp: ResourceProfile): Unit
```

`addResourceProfile` [检查给定的 ResourceProfile 是否受支持](#isSupported)。

`addResourceProfile` 根据 [ResourceProfile ID](ResourceProfile.md#id) 判断给定的 [ResourceProfile](ResourceProfile.md) 是否已注册。如果尚未注册，就将其加入注册表 [resourceProfileIdToResourceProfile](#resourceProfileIdToResourceProfile)。

对于新的 `ResourceProfile`，`addResourceProfile` 会从给定的 [ResourceProfile](ResourceProfile.md) 获取[限制性资源](ResourceProfile.md#limitingResource)（这样做只是为了提前计算限制性资源），并记录如下 INFO 日志：

```text
Added ResourceProfile id: [id]
```

最后（对于新的 `ResourceProfile`），`addResourceProfile` 调用 [LiveListenerBus](#listenerBus) 的 [post](../scheduler/LiveListenerBus.md#post) 方法发布一个 [SparkListenerResourceProfileAdded](../SparkListenerEvent.md#SparkListenerResourceProfileAdded) 事件。

---

以下情况会使用 `addResourceProfile`：

* 使用 [RDD.withResources](../rdd/RDD.md#withResources) 算子时
* 创建 `ResourceProfileManager`（并注册[默认资源配置](#defaultProfile)）时
* 调用 `DAGScheduler` 的 [mergeResourceProfilesForStage](../scheduler/DAGScheduler.md#mergeResourceProfilesForStage) 时

## 动态分配 { #dynamicEnabled }

[创建](#creating-instance)时，`ResourceProfileManager` 把 `dynamicEnabled` 标志初始化为 [isDynamicAllocationEnabled](../Utils.md#isDynamicAllocationEnabled) 的结果。

以下情况会使用 `dynamicEnabled` 标志：

* [isSupported](#isSupported)
* [canBeScheduled](#canBeScheduled)

## isSupported { #isSupported }

```scala
isSupported(
  rp: ResourceProfile): Boolean
```

`isSupported`……FIXME

## canBeScheduled { #canBeScheduled }

```scala
canBeScheduled(
  taskRpId: Int,
  executorRpId: Int): Boolean
```

`canBeScheduled` 断言给定的 `taskRpId` 和 `executorRpId` 都是[有效的 ResourceProfile ID](#resourceProfileIdToResourceProfile)，否则抛出 `AssertionError`：

```text
Tasks and executors must have valid resource profile id
```

`canBeScheduled` [查找 ResourceProfile](#resourceProfileFromId)。

满足以下任一条件时，`canBeScheduled` 返回 `true`：

1. 给定的 `taskRpId` 和 `executorRpId` 相同
1. 禁用了[动态分配](#dynamicEnabled)，且该 `ResourceProfile` 是 [TaskResourceProfile](TaskResourceProfile.md)

---

以下情况会使用 `canBeScheduled`：

* 调用 `TaskSchedulerImpl` 的 [resourceOfferSingleTaskSet](../scheduler/TaskSchedulerImpl.md#resourceOfferSingleTaskSet) 和 [calculateAvailableSlots](../scheduler/TaskSchedulerImpl.md#calculateAvailableSlots) 时

## 日志 { #logging }

为 `org.apache.spark.resource.ResourceProfileManager` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.ResourceProfileManager.name = org.apache.spark.resource.ResourceProfileManager
logger.ResourceProfileManager.level = all
```

参见[日志](../spark-logging.md)。

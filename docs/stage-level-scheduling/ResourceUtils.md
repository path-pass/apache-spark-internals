# ResourceUtils { #resourceutils }

## 注册 SparkConf 中的任务资源请求 { #addTaskResourceRequests }

```scala
addTaskResourceRequests(
  sparkConf: SparkConf,
  treqs: TaskResourceRequests): Unit
```

`addTaskResourceRequests` 把给定 [SparkConf](../SparkConf.md) 中的所有任务资源请求注册到给定的 [TaskResourceRequests](TaskResourceRequests.md) 中。

---

`addTaskResourceRequests` 调用 [listResourceIds](#listResourceIds)，传入给定的 [SparkConf](../SparkConf.md) 和组件名 `spark.task`。

对每个发现的 [ResourceID](ResourceID.md)，`addTaskResourceRequests` 执行以下操作：

1. [查找所有](../SparkConf.md#getAllWithPrefix)以 [confPrefix](ResourceID.md#confPrefix) 为前缀的设置
1. 查找 `amount` 设置（找不到则抛出 `SparkException`）
1. 在给定的 [TaskResourceRequests](TaskResourceRequests.md) 中[注册](TaskResourceRequests.md#resource)名为 [resourceName](ResourceID.md#resourceName)、数量为 `amount` 的资源请求

---

以下情况会使用 `addTaskResourceRequests`：

* 从 `ResourceProfile` 获取[默认任务资源请求](ResourceProfile.md#getDefaultTaskResources)时

## 列出所有已配置的资源 { #listResourceIds }

```scala
listResourceIds(
  sparkConf: SparkConf,
  componentName: String): Seq[ResourceID]
```

`listResourceIds` 请求给定的 [SparkConf](../SparkConf.md) [查找键以如下模式为前缀的所有 Spark 设置](../SparkConf.md#getAllWithPrefix)：

```text
[componentName].resource.
```

??? note "内部细节"
    `listResourceIds` 从 [SparkConf](../SparkConf.md) 获取已去掉前缀的资源相关设置（例如，`spark.my_component.resource.gpu.amount` 变成 `gpu.amount`）。

    ```scala title="Example"
    // Use the following to start spark-shell
    // ./bin/spark-shell -c spark.my_component.resource.gpu.amount=5
    
    val sparkConf = sc.getConf

    // Component names must start with `spark.` prefix
    // Spark assumes valid Spark settings start with `spark.` prefix
    val componentName = "spark.my_component"

    // this is copied verbatim from ResourceUtils.listResourceIds
    // Note that `resource` is hardcoded
    sparkConf.getAllWithPrefix(s"$componentName.resource.").foreach(println)

    // (gpu.amount,5)
    ```

`listResourceIds` 断言资源设置中包含 `.`（点号），用来分隔资源名称和配置项，否则抛出以下 `SparkException`：

```text
You must specify an amount config for resource: [key] config: [componentName].resource.[key]
```

??? note "SPARK-43947"
    虽然异常消息说的是 `You must specify an amount config for resource`，但实际上只检查了点号。

    ```text
    // Use the following to start spark-shell
    // 1. No amount config specified
    // 2. spark.driver is a Spark built-in resource
    // ./bin/spark-shell -c spark.driver.resource.gpu=5
    ```

    该问题已提交至 JIRA，参见 [SPARK-43947](https://issues.apache.org/jira/browse/SPARK-43947)。

最后，`listResourceIds` 使用给定的 `componentName` 和发现的资源名称，为每个资源创建一个 [ResourceID](ResourceID.md)。

---

以下情况会使用 `listResourceIds`：

* 调用 `ResourceUtils` 的 [parseAllResourceRequests](#parseAllResourceRequests)、[addTaskResourceRequests](#addTaskResourceRequests)、[parseResourceRequirements](#parseResourceRequirements)、[parseAllocatedOrDiscoverResources](#parseAllocatedOrDiscoverResources) 时

## parseAllResourceRequests { #parseAllResourceRequests }

```scala
parseAllResourceRequests(
  sparkConf: SparkConf,
  componentName: String): Seq[ResourceRequest]
```

`parseAllResourceRequests`……FIXME

使用时机 | componentName
-----|--------------
 [ResourceProfile](ResourceProfile.md#getDefaultExecutorResources) | `spark.executor`
 [ResourceUtils](#getOrDiscoverAllResources) |
 `KubernetesUtils` ([Spark on Kubernetes]({{ book.spark_k8s }}/KubernetesUtils)) |

---

以下情况会使用 `parseAllResourceRequests`：

* 从 `ResourceProfile` 获取[默认 executor 资源请求](ResourceProfile.md#getDefaultExecutorResources)时
* 调用 `ResourceUtils` 的 [getOrDiscoverAllResources](#getOrDiscoverAllResources) 时
* 调用 `KubernetesUtils`（[Spark on Kubernetes]({{ book.spark_k8s }}/KubernetesUtils)）的 `buildResourcesQuantities` 时

## getOrDiscoverAllResources { #getOrDiscoverAllResources }

```scala
getOrDiscoverAllResources(
  sparkConf: SparkConf,
  componentName: String,
  resourcesFileOpt: Option[String]): Map[String, ResourceInformation]
```

`getOrDiscoverAllResources`……FIXME

使用时机 | componentName | resourcesFileOpt
-----|---------------|-----------------
 `SparkContext` | `spark.driver` | [spark.driver.resourcesFile](../configuration-properties.md#spark.driver.resourcesFile)
 `Worker` ([Spark Standalone]({{ book.spark_standalone }}/Worker)) | `spark.worker` | [spark.worker.resourcesFile](../configuration-properties.md#spark.worker.resourcesFile)

---

以下情况会使用 `getOrDiscoverAllResources`：

* 创建 `SparkContext`（并初始化 [_resources](../SparkContext.md#_resources)）时
* 调用 `Worker`（[Spark Standalone]({{ book.spark_standalone }}/Worker)）的 `setupWorkerResources` 时

### parseAllocatedOrDiscoverResources { #parseAllocatedOrDiscoverResources }

```scala
parseAllocatedOrDiscoverResources(
  sparkConf: SparkConf,
  componentName: String,
  resourcesFileOpt: Option[String]): Seq[ResourceAllocation]
```

`parseAllocatedOrDiscoverResources`……FIXME

## parseResourceRequirements（Spark Standalone） { #parseResourceRequirements }

```scala
parseResourceRequirements(
  sparkConf: SparkConf,
  componentName: String): Seq[ResourceRequirement]
```

`parseResourceRequirements`……FIXME

!!! note "componentName"
    这些用例似乎仅适用于 [Spark Standalone]({{ book.spark_standalone }})，其中 `componentName` 似乎总是 `spark.driver`。

---

以下情况会使用 `parseResourceRequirements`：

* 调用 `ClientEndpoint`（[Spark Standalone]({{ book.spark_standalone }}/ClientEndpoint)）的 `onStart` 时
* 调用 `StandaloneSubmitRequestServlet`（[Spark Standalone]({{ book.spark_standalone }}/StandaloneRestServer#StandaloneSubmitRequestServlet)）的 `buildDriverDescription` 时

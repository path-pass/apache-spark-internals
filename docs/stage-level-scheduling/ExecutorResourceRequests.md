# ExecutorResourceRequests { #executorresourcerequests }

`ExecutorResourceRequests` 是一组 [ExecutorResourceRequest](ExecutorResourceRequest.md)。Spark 开发者可以通过编程方式为 RDD 指定资源需求，这些需求在阶段级别生效：

* `cores`
* `memory`
* `memoryOverhead`
* `offHeap`
* `pyspark.memory`
* [自定义资源](#resource)

## 创建实例 { #creating-instance }

创建 `ExecutorResourceRequests` 不需要参数。

以下情况会创建 `ExecutorResourceRequests`：

* 使用 `ResourceProfile` 工具[获取任务所需的默认 executor 资源请求](ResourceProfile.md#getDefaultExecutorResources)时

## Serializable { #serializable }

`ExecutorResourceRequests` 实现了 `Serializable` 接口（[Java]({{ java.api }}/java/io/Serializable.html)）。

## <span id="resource"> resource { #resource }

```scala
resource(
  resourceName: String,
  amount: Long,
  discoveryScript: String = "",
  vendor: String = ""): this.type
```

`resource` 创建一个 [ExecutorResourceRequest](ExecutorResourceRequest.md)，并以 `resourceName` 为名注册。

以下情况会使用 `resource`：

* 使用 `ResourceProfile` 工具获取[默认 executor 资源](ResourceProfile.md#getDefaultExecutorResources)时

## <span id="toString"> 文本表示 { #text-representation }

`ExecutorResourceRequests` 的文本表示如下：

```text
Executor resource requests: [_executorResources]
```

## 演示 { #demo }

```scala
import org.apache.spark.resource.ExecutorResourceRequests
val executorResources = new ExecutorResourceRequests()
  .memory("2g")
  .memoryOverhead("512m")
  .cores(8)
  .resource(
    resourceName = "my-custom-resource",
    amount = 1,
    discoveryScript = "/this/is/path/to/discovery/script.sh",
    vendor = "pl.japila")
```

```text
scala> println(executorResources)
Executor resource requests: {memoryOverhead=name: memoryOverhead, amount: 512, script: , vendor: , memory=name: memory, amount: 2048, script: , vendor: , cores=name: cores, amount: 8, script: , vendor: , my-custom-resource=name: my-custom-resource, amount: 1, script: /this/is/path/to/discovery/script.sh, vendor: pl.japila}
```

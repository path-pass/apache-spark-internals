# ResourceProfileBuilder { #resourceprofilebuilder }

`ResourceProfileBuilder` 是一个支持链式调用的 API，供 Spark 开发者[构建 ResourceProfile](#build)（以便与 RDD 关联）。

??? note "Scala 和 Python API 中均可用"
    `ResourceProfileBuilder` 在 Scala 和 Python API 中均可用。

## 创建实例 { #creating-instance }

创建 `ResourceProfileBuilder` 不需要参数。

## 构建 ResourceProfile { #build }

```scala
build: ResourceProfile
```

`build` 创建一个 [ResourceProfile](ResourceProfile.md)：

* 如果 [_executorResources](#_executorResources) 未定义，创建 [TaskResourceProfile](TaskResourceProfile.md)
* 否则，使用 [executorResources](#executorResources) 和 [taskResources](#taskResources) 创建 [ResourceProfile](ResourceProfile.md)

### executor 资源 { #executorResources }

```scala
executorResources: Map[String, ExecutorResourceRequest]
```

`executorResources`……FIXME

### <span id="_taskResources"> 任务资源 { #taskResources }

```scala
taskResources: Map[String, TaskResourceRequest]
```

`taskResources` 是用户指定的 [TaskResourceRequest](TaskResourceRequest.md) 集合，按资源名称索引。

`taskResources` 通过 [require](#require) 方法指定。

可以使用 [clearTaskResourceRequests](#clearTaskResourceRequests) 方法移除 `taskResources`。

可以使用 [toString](#toString) 方法打印 `taskResources`。

以下情况会使用 `taskResources`：

* 请求 `ResourceProfileBuilder` [构建 ResourceProfile](#build) 时

## 演示 { #demo }

```scala
import org.apache.spark.resource.ResourceProfileBuilder
val rp1 = new ResourceProfileBuilder()

import org.apache.spark.resource.ExecutorResourceRequests
val execReqs = new ExecutorResourceRequests().cores(4).resource("gpu", 4)

import org.apache.spark.resource.ExecutorResourceRequests
val taskReqs = new TaskResourceRequests().cpus(1).resource("gpu", 1)

rp1.require(execReqs).require(taskReqs)
val rprof1 = rp1.build
```

```scala
val rpManager = sc.resourceProfileManager // (1)!
rpManager.addResourceProfile(rprof1)
```

1. 注意：`resourceProfileManager` 是 `private[spark]`

# TaskResourceRequests { #taskresourcerequests }

`TaskResourceRequests` 是一个便捷 API，用于处理 [TaskResourceRequests](#_taskResources)（名字也由此而来 😉）。

可以通过 [ResourceProfileBuilder](ResourceProfileBuilder.md) 将 `TaskResourceRequests` [指定](ResourceProfileBuilder.md#require)为所需的任务资源请求。

`TaskResourceRequests` 可以通过以 `spark.task` 为前缀的[配置属性](ResourceUtils.md#addTaskResourceRequests)指定。

资源名称 | 注册方法
--------------|-----------
 `cpus` | [cpus](#cpus)
 用户定义的名称 | [resource](#resource)、[addRequest](#addRequest)

## 创建实例 { #creating-instance }

创建 `TaskResourceRequests` 不需要参数。

以下情况会创建 `TaskResourceRequests`：

* 从 `ResourceProfile` 获取[默认任务资源请求](ResourceProfile.md#getDefaultTaskResources)时

## Serializable { #serializable }

`TaskResourceRequests` 实现了 `Serializable` 接口（[Java]({{ java.api }}/java/io/Serializable.html)）。

## cpus { #cpus }

```scala
cpus(
  amount: Int): this.type
```

`cpus` 在注册表 [_taskResources](#_taskResources) 中以 `cpus` 为名注册一个 [TaskResourceRequest](TaskResourceRequest.md)，其资源名称为 `cpus`，数量为给定的 `amount`。

!!! note "支持链式调用的 API"
    `cpus` 是支持链式调用的 API 的一部分（这也是返回类型 `this.type` 看起来有些奇怪的原因）。

---

以下情况会使用 `cpus`：

* 从 `ResourceProfile` 获取[默认任务资源请求](#getDefaultTaskResources)时

## _taskResources { #_taskResources }

```scala
_taskResources: ConcurrentHashMap[String, TaskResourceRequest]
```

`_taskResources` 是按资源名称保存 [TaskResourceRequest](TaskResourceRequest.md) 的集合。

`_taskResources` 可以通过 [requests](#requests) 访问。

## requests { #requests }

```scala
requests: Map[String, TaskResourceRequest]
```

`requests` 将 [_taskResources](#_taskResources) 转换为 Scala 集合后返回。

---

以下情况会使用 `requests`：

* 从 `ResourceProfile` 获取[默认任务资源请求](#getDefaultTaskResources)时
* 调用 `ResourceProfileBuilder` 的 [require](ResourceProfileBuilder.md#require) 时
* 获取 `TaskResourceRequests` 的[字符串表示](#toString)时

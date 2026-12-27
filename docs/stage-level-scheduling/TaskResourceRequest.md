# TaskResourceRequest { #taskresourcerequest }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`TaskResourceRequest` 描述每个任务对某一种资源的需求，配合 [ResourceProfile](ResourceProfile.md) 用于阶段级调度。

`TaskResourceRequest` 是可序列化的（`Serializable`）。

!!! tip

    通常不直接创建 `TaskResourceRequest`，而是使用更方便的 [TaskResourceRequests](TaskResourceRequests.md)。

## 创建实例 { #creating-instance }

创建 `TaskResourceRequest` 需要以下参数：

* <span id="resourceName"> 资源名（例如 `cpus` 或 `gpu`）
* <span id="amount"> 数量

`amount` 必须小于或等于 `1.0`，或者是整数。小数表示多个任务共用一份资源：例如，`0.5` 表示每个资源地址可以同时运行 2 个任务。

[ResourceProfile](ResourceProfile.md) 的限制更严格：小数不能大于 `0.5`。只包含任务资源的 `TaskResourceProfile` 没有这项限制。

以下情况会创建 `TaskResourceRequest`：

* 使用 [TaskResourceRequests](TaskResourceRequests.md) 指定 CPU 或自定义资源的数量时
* 从 JSON 或 Protobuf 还原 [ResourceProfile](ResourceProfile.md) 的信息时

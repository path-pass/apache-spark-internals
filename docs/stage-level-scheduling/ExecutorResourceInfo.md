# ExecutorResourceInfo { #executorresourceinfo }

`ExecutorResourceInfo` 是一种 [ResourceAllocator](ResourceAllocator.md)。

## 创建实例 { #creating-instance }

创建 `ExecutorResourceInfo` 需要以下参数：

* <span id="name"> 资源名称
* <span id="addresses"> 地址
* <span id="numParts">（每个地址的）槽位数

以下情况会创建 `ExecutorResourceInfo`：

* 请求 `DriverEndpoint` [处理 RegisterExecutor 事件](../scheduler/DriverEndpoint.md#RegisterExecutor)时

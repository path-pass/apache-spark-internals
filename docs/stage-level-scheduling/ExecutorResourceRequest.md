# ExecutorResourceRequest { #executorresourcerequest }

## 创建实例 { #creating-instance }

创建 `ExecutorResourceRequest` 需要以下参数：

* <span id="resourceName"> 资源名称
* <span id="amount"> 数量
* <span id="discoveryScript"> 资源发现脚本
* <span id="vendor"> 供应商

以下情况会创建 `ExecutorResourceRequest`：

* 调用 `ExecutorResourceRequests` 的 [memory](ExecutorResourceRequests.md)、[offHeapMemory](ExecutorResourceRequests.md)、[memoryOverhead](ExecutorResourceRequests.md)、[pysparkMemory](ExecutorResourceRequests.md)、[cores](ExecutorResourceRequests.md) 和 [resource](ExecutorResourceRequests.md#resource) 时
* 使用 `JsonProtocol` 工具执行 [executorResourceRequestFromJson](../history-server/JsonProtocol.md) 时

## Serializable { #serializable }

`ExecutorResourceRequest` 实现了 `Serializable` 接口（[Java]({{ java.api }}/java/io/Serializable.html)）。

# ExecutorDeadException { #executordeadexception }

`ExecutorDeadException` 是一种 `SparkException`。

## 创建实例 { #creating-instance }

创建 `ExecutorDeadException` 需要以下参数：

* <span id="message"> 错误消息

以下情况会创建 `ExecutorDeadException`：

* 请求 `NettyBlockTransferService` [拉取数据块](storage/NettyBlockTransferService.md#fetchBlocks)时

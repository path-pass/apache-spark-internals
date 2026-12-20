# MapOutputTrackerMasterEndpoint { #mapoutputtrackermasterendpoint }

`MapOutputTrackerMasterEndpoint` 是 [MapOutputTrackerMaster](MapOutputTrackerMaster.md) 的 [RpcEndpoint](../rpc/RpcEndpoint.md)。

`MapOutputTrackerMasterEndpoint` 在 [driver](../SparkEnv.md#create) 上以 **MapOutputTracker** 为名注册。

## 创建实例 { #creating-instance }

创建 `MapOutputTrackerMasterEndpoint` 需要以下参数：

* <span id="rpcEnv"> [RpcEnv](../rpc/RpcEnv.md)
* <span id="tracker"> [MapOutputTrackerMaster](MapOutputTrackerMaster.md)
* <span id="conf"> [SparkConf](../SparkConf.md)

以下情况会创建 `MapOutputTrackerMasterEndpoint`：

* 为 driver 和 executor [创建](../SparkEnv.md#create) `SparkEnv` 时

创建过程中，`MapOutputTrackerMasterEndpoint` 会记录如下 DEBUG 日志：

```text
init
```

## <span id="receiveAndReply"><span id="messages"> 消息 { #messages }

### <span id="GetMapOutputStatuses"> GetMapOutputStatuses { #getmapoutputstatuses }

```scala
GetMapOutputStatuses(
  shuffleId: Int)
```

从 `MapOutputTrackerWorker` 获取[给定 shuffle ID 的 shuffle map 输出](MapOutputTrackerWorker.md#getStatuses)时发布

收到该消息时，`MapOutputTrackerMasterEndpoint` 会记录如下 INFO 日志：

```text
Asked to send map output locations for shuffle [shuffleId] to [hostPort]
```

最后，`MapOutputTrackerMasterEndpoint` 调用 [MapOutputTrackerMaster](#tracker) 的 [post](MapOutputTrackerMaster.md#post)，发布一条包含传入的 `shuffleId` 的 `GetMapOutputMessage`。`MapOutputTrackerMaster` 返回的任何结果都作为响应。

### <span id="StopMapOutputTracker"> StopMapOutputTracker { #stopmapoutputtracker }

调用 `MapOutputTrackerMaster` 的 [stop](MapOutputTrackerMaster.md#stop) 时发布。

收到该消息时，`MapOutputTrackerMasterEndpoint` 会记录如下 INFO 日志：

```text
MapOutputTrackerMasterEndpoint stopped!
```

`MapOutputTrackerMasterEndpoint` 回复 `true` 以确认该请求，然后[停止](../rpc/RpcEndpoint.md#stop)。

## 日志 { #logging }

为 `org.apache.spark.MapOutputTrackerMasterEndpoint` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.MapOutputTrackerMasterEndpoint=ALL
```

参见[日志](../spark-logging.md)。

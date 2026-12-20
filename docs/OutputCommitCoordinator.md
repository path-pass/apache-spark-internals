# OutputCommitCoordinator { #outputcommitcoordinator }

以下内容摘自 scaladoc。这是一个 `private[spark]` 类，因此只能在[源代码]({{ spark.github }}/core/src/main/scala/org/apache/spark/scheduler/OutputCommitCoordinator.scala#L37-L45)中看到：

> Authority that decides whether tasks can commit output to HDFS. Uses a "first committer wins" policy.
>
>（该组件负责裁定任务能否将输出提交到 HDFS，采用“先提交者胜出”的策略。）
>
> OutputCommitCoordinator is instantiated in both the drivers and executors. On executors, it is configured with a reference to the driver's OutputCommitCoordinatorEndpoint, so requests to commit output will be forwarded to the driver's OutputCommitCoordinator.
>
>（driver 和 executor 上都会实例化 OutputCommitCoordinator。在 executor 上，它持有指向 driver 上的 OutputCommitCoordinatorEndpoint 的引用，因此提交输出的请求会被转发给 driver 上的 OutputCommitCoordinator。）
>
> This class was introduced in [SPARK-4879](https://issues.apache.org/jira/browse/SPARK-4879); see that JIRA issue (and the associated pull requests) for an extensive design discussion.
>
>（该类在 [SPARK-4879](https://issues.apache.org/jira/browse/SPARK-4879) 中引入，详细的设计讨论参见该 JIRA 工单及相关的拉取请求。）

## 创建实例 { #creating-instance }

创建 `OutputCommitCoordinator` 需要以下参数：

* <span id="conf"> [SparkConf](SparkConf.md)
* <span id="isDriver"> `isDriver` 标志

以下情况会创建 `OutputCommitCoordinator`：

* 使用 `SparkEnv` 工具[在 driver 上创建 SparkEnv](SparkEnv.md#create) 时

## <span id="coordinatorRef"> OutputCommitCoordinator RPC 端点 { #outputcommitcoordinator-rpc-endpoint }

```scala
coordinatorRef: Option[RpcEndpointRef]
```

使用 `SparkEnv` 工具[创建“基础”SparkEnv](SparkEnv.md#create) 时，`OutputCommitCoordinator` 会以 **OutputCommitCoordinator** 为名，通过 `OutputCommitCoordinatorEndpoint` RPC 端点注册到 driver 上的 [RPC 环境](rpc/index.md)中。executor 持有指向 driver 上该端点的 [RpcEndpointRef](rpc/RpcEndpointRef.md)。

执行 [canCommit](#canCommit) 时，executor 通过 `coordinatorRef` 向 `OutputCommitCoordinator` 发送 `AskPermissionToCommitOutput`。

执行 [stop](#stop) 时，通过 `coordinatorRef` 停止 driver 上的 `OutputCommitCoordinator`。

## <span id="canCommit"> canCommit { #cancommit }

```scala
canCommit(
  stage: Int,
  stageAttempt: Int,
  partition: Int,
  attemptNumber: Int): Boolean
```

`canCommit` 创建一条 `AskPermissionToCommitOutput` 消息，并把它异步发送给 [OutputCommitCoordinator RPC 端点](#coordinatorRef)。

以下情况会使用 `canCommit`：

* 在启用配置属性 `spark.hadoop.outputCommitCoordination.enabled` 的情况下调用 `SparkHadoopMapRedUtil` 的 `commitTask` 时
* 使用 `DataWritingSparkTask`（[Spark SQL]({{ book.spark_sql }}/DataWritingSparkTask)）工具执行 `run` 时

## <span id="handleAskPermissionToCommit"> handleAskPermissionToCommit { #handleaskpermissiontocommit }

```scala
handleAskPermissionToCommit(
  stage: Int,
  stageAttempt: Int,
  partition: Int,
  attemptNumber: Int): Boolean
```

`handleAskPermissionToCommit`……FIXME

以下情况会使用 `handleAskPermissionToCommit`：

* 请求 `OutputCommitCoordinatorEndpoint` 处理由 [canCommit](#canCommit) 发出的 `AskPermissionToCommitOutput` 消息时

## 日志 { #logging }

为 `org.apache.spark.scheduler.OutputCommitCoordinator` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.scheduler.OutputCommitCoordinator=ALL
```

参见[日志](spark-logging.md)。

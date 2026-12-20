# ExecutorBackend { #executorbackend }

`ExecutorBackend` 是 [executor 后端](#implementations)的[抽象](#contract)（[TaskRunner](TaskRunner.md) 通过它向调度器[报告任务状态更新](#statusUpdate)）。

![ExecutorBackend 接收来自 TaskRunner 的通知](../images/executor/ExecutorBackend.png)

`ExecutorBackend` 充当 executor 与 driver 之间的桥梁。

## 契约 { #contract }

### 报告任务状态 { #statusUpdate }

```scala
statusUpdate(
  taskId: Long,
  state: TaskState,
  data: ByteBuffer): Unit
```

向调度器报告指定任务的状态

参见：

* [CoarseGrainedExecutorBackend](CoarseGrainedExecutorBackend.md#statusUpdate)

以下情况会使用：

* 请求 `TaskRunner` [运行任务](TaskRunner.md#run)时

## 实现 { #implementations }

* [CoarseGrainedExecutorBackend](CoarseGrainedExecutorBackend.md)
* [LocalSchedulerBackend](../local/LocalSchedulerBackend.md)
* `MesosExecutorBackend`

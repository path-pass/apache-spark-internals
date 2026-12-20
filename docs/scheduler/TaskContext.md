# TaskContext { #taskcontext }

`TaskContext` 是[任务上下文](#implementations)的[抽象](#contract)。

## 契约（部分） { #contract-subset }

### <span id="addTaskCompletionListener"> addTaskCompletionListener { #addtaskcompletionlistener }

```scala
addTaskCompletionListener[U](
  f: (TaskContext) => U): TaskContext
addTaskCompletionListener(
  listener: TaskCompletionListener): TaskContext
```

注册一个 [TaskCompletionListener](../TaskCompletionListener.md)

```scala
val rdd = sc.range(0, 5, numSlices = 1)

import org.apache.spark.TaskContext
val printTaskInfo = (tc: TaskContext) => {
  val msg = s"""|-------------------
                |partitionId:   ${tc.partitionId}
                |stageId:       ${tc.stageId}
                |attemptNum:    ${tc.attemptNumber}
                |taskAttemptId: ${tc.taskAttemptId}
                |-------------------""".stripMargin
  println(msg)
}

rdd.foreachPartition { _ =>
  val tc = TaskContext.get
  tc.addTaskCompletionListener(printTaskInfo)
}
```

### <span id="addTaskFailureListener"> addTaskFailureListener { #addtaskfailurelistener }

```scala
addTaskFailureListener(
  f: (TaskContext, Throwable) => Unit): TaskContext
addTaskFailureListener(
  listener: TaskFailureListener): TaskContext
```

注册一个 [TaskFailureListener](../TaskFailureListener.md)

```scala
val rdd = sc.range(0, 2, numSlices = 2)

import org.apache.spark.TaskContext
val printTaskErrorInfo = (tc: TaskContext, error: Throwable) => {
  val msg = s"""|-------------------
                |partitionId:   ${tc.partitionId}
                |stageId:       ${tc.stageId}
                |attemptNum:    ${tc.attemptNumber}
                |taskAttemptId: ${tc.taskAttemptId}
                |error:         ${error.toString}
                |-------------------""".stripMargin
  println(msg)
}

val throwExceptionForOddNumber = (n: Long) => {
  if (n % 2 == 1) {
    throw new Exception(s"No way it will pass for odd number: $n")
  }
}

// FIXME It won't work.
rdd.map(throwExceptionForOddNumber).foreachPartition { _ =>
  val tc = TaskContext.get
  tc.addTaskFailureListener(printTaskErrorInfo)
}

// Listener registration matters.
rdd.mapPartitions { (it: Iterator[Long]) =>
  val tc = TaskContext.get
  tc.addTaskFailureListener(printTaskErrorInfo)
  it
}.map(throwExceptionForOddNumber).count
```

### <span id="fetchFailed"> fetchFailed { #fetchfailed }

```scala
fetchFailed: Option[FetchFailedException]
```

以下情况会使用：

* 调用 `TaskRunner` 的 [run](../executor/TaskRunner.md#run) 时

### <span id="getKillReason"> getKillReason { #getkillreason }

```scala
getKillReason(): Option[String]
```

### <span id="getLocalProperty"> getLocalProperty { #getlocalproperty }

```scala
getLocalProperty(
  key: String): String
```

按 `key` 查找[本地属性](../SparkContext.md#localProperties)

### <span id="getMetricsSources"> getMetricsSources { #getmetricssources }

```scala
getMetricsSources(
  sourceName: String): Seq[Source]
```

按名称查找 [Source](../metrics/Source.md)

### <span id="registerAccumulator"> 注册累加器 { #registering-accumulator }

```scala
registerAccumulator(
  a: AccumulatorV2[_, _]): Unit
```

注册一个 [AccumulatorV2](../accumulators/AccumulatorV2.md)

以下情况会使用：

* 请求 `AccumulatorV2` [反序列化自身](../accumulators/AccumulatorV2.md#readObject)时

### 资源 { #resources }

```scala
resources(): Map[String, ResourceInformation]
```

分配给当前任务的资源（名称）

参见：

* [TaskContextImpl](TaskContextImpl.md#resources)

### <span id="taskMetrics"> taskMetrics { #taskmetrics }

```scala
taskMetrics(): TaskMetrics
```

[TaskMetrics](../executor/TaskMetrics.md)

### 其他 { #others }

!!! important
    还有其他一些方法，但看起来没什么意思。

## 实现 { #implementations }

* [BarrierTaskContext](../barrier-execution-mode/BarrierTaskContext.md)
* [TaskContextImpl](TaskContextImpl.md)

## <span id="Serializable"> Serializable { #serializable }

`TaskContext` 实现了 `Serializable` 接口（[Java]({{ java.api }}/java/io/Serializable.html)）。

## <span id="get"> 访问 TaskContext { #accessing-taskcontext }

```scala
get(): TaskContext
```

`get` 返回线程本地的 `TaskContext` 实例。

```scala
import org.apache.spark.TaskContext
val tc = TaskContext.get
```

```scala
val rdd = sc.range(0, 3, numSlices = 3)

assert(rdd.partitions.size == 3)

rdd.foreach { n =>
  import org.apache.spark.TaskContext
  val tc = TaskContext.get
  val msg = s"""|-------------------
                |partitionId:   ${tc.partitionId}
                |stageId:       ${tc.stageId}
                |attemptNum:    ${tc.attemptNumber}
                |taskAttemptId: ${tc.taskAttemptId}
                |-------------------""".stripMargin
  println(msg)
}
```

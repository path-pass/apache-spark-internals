# JobWaiter { #jobwaiter }

`JobWaiter` 是一个 [JobListener](JobListener.md)，监听任务事件，以便获知[所有任务何时都已成功完成，或作业何时失败](#jobPromise)。

## 创建实例 { #creating-instance }

创建 `JobWaiter` 需要以下参数：

* <span id="dagScheduler"> [DAGScheduler](DAGScheduler.md)
* <span id="jobId"> 作业 ID
* <span id="totalTasks"> 任务总数
* <span id="resultHandler"> 结果处理函数（`(Int, T) => Unit`）

请求 `DAGScheduler` 提交[作业](DAGScheduler.md#submitJob)或 [map 阶段](DAGScheduler.md#submitMapStage)时会创建 `JobWaiter`。

## <span id="jobPromise"> Scala Promise { #scala-promise }

```scala
jobPromise: Promise[Unit]
```

`jobPromise` 是一个 Scala [Promise]({{ scala.api }}/scala/concurrent/Promise.html)，当[所有任务都成功完成](#taskSucceeded)或作业[因异常而失败](#jobFailed)时，该 Promise 就会完成。

## <span id="taskSucceeded"> taskSucceeded { #tasksucceeded }

```scala
taskSucceeded(
  index: Int,
  result: Any): Unit
```

`taskSucceeded` 以给定的 `index` 和 `result` 为参数，调用[结果处理函数](#resultHandler)。

所有[任务](#totalTasks)都完成后，`taskSucceeded` 把该 JobWaiter 标记为已成功完成。

`taskSucceeded` 是 [JobListener](JobListener.md#taskSucceeded) 抽象的一部分。

## <span id="jobFailed"> jobFailed { #jobfailed }

```scala
jobFailed(
  exception: Exception): Unit
```

`jobFailed` 把该 JobWaiter 标记为失败。

`jobFailed` 是 [JobListener](JobListener.md#jobFailed) 抽象的一部分。

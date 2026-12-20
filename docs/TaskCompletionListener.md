---
tags:
  - DeveloperApi
---

# TaskCompletionListener { #taskcompletionlistener }

`TaskCompletionListener` [扩展](#contract)了 `EventListener`（[Java]({{ java.api }}/java/util/EventListener.html)）抽象，使[任务监听器](#implementations)能够[在任务完成时](#onTaskCompletion)收到通知。

## 契约 { #contract }

### <span id="onTaskCompletion"> onTaskCompletion { #ontaskcompletion }

```scala
onTaskCompletion(
  context: TaskContext): Unit
```

以下情况会使用：

* 调用 `TaskContextImpl` 的 [addTaskCompletionListener](scheduler/TaskContextImpl.md#addTaskCompletionListener) 时任务已经完成，或调用其 [markTaskCompleted](scheduler/TaskContextImpl.md#markTaskCompleted) 时
* 调用 `ShuffleFetchCompletionListener` 的 [onComplete](storage/ShuffleFetchCompletionListener.md#onComplete) 时

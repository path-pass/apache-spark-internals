---
tags:
  - DeveloperApi
---

# TaskFailureListener { #taskfailurelistener }

`TaskFailureListener` [扩展](#contract)了 `EventListener`（[Java]({{ java.api }}/java/util/EventListener.html)）抽象，使[任务监听器](#implementations)能够[在任务失败时](#onTaskFailure)收到通知。

## 契约 { #contract }

### <span id="onTaskFailure"> onTaskFailure { #ontaskfailure }

```scala
onTaskFailure(
  context: TaskContext,
  error: Throwable): Unit
```

以下情况会使用：

* 调用 `TaskContextImpl` 的 [addTaskFailureListener](scheduler/TaskContextImpl.md#addTaskFailureListener) 时任务已经失败，或调用其 [markTaskFailed](scheduler/TaskContextImpl.md#markTaskFailed) 时

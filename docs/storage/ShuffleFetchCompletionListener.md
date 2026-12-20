# ShuffleFetchCompletionListener { #shufflefetchcompletionlistener }

`ShuffleFetchCompletionListener` 是一种 [TaskCompletionListener](../TaskCompletionListener.md)，[ShuffleBlockFetcherIterator](#data) 用它在所属任务完成后进行[清理](ShuffleBlockFetcherIterator.md#cleanup)。

## 创建实例 { #creating-instance }

创建 `ShuffleFetchCompletionListener` 需要以下参数：

* <span id="data"> [ShuffleBlockFetcherIterator](ShuffleBlockFetcherIterator.md)

以下情况会创建 `ShuffleFetchCompletionListener`：

* [创建](ShuffleBlockFetcherIterator.md#onCompleteCallback) `ShuffleBlockFetcherIterator` 时

## <span id="onTaskCompletion"><span id="onComplete"> onTaskCompletion { #ontaskcompletion }

```scala
onTaskCompletion(
  context: TaskContext): Unit
```

`onTaskCompletion` 是 [TaskCompletionListener](../TaskCompletionListener.md#onTaskCompletion) 抽象的一部分。

如果 [ShuffleBlockFetcherIterator](#data) 可用，`onTaskCompletion` 会调用它的 [cleanup](ShuffleBlockFetcherIterator.md#cleanup)。

最后，`onTaskCompletion` 把对 [ShuffleBlockFetcherIterator](#data) 的引用置为 null，使其可以被垃圾回收。

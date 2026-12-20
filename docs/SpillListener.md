# SpillListener { #spilllistener }

`SpillListener` 是一种 [SparkListener](SparkListener.md)，它拦截（*监听*）以下事件，用于检测作业中的溢写：

* [onTaskEnd](#onTaskEnd)
* [onStageCompleted](#onStageCompleted)

`SpillListener` 仅用于测试。

## 创建实例 { #creating-instance }

创建 `SpillListener` 不需要任何输入参数。

调用 `TestUtils` 的 `assertSpilled` 和 `assertNotSpilled` 时，会创建 `SpillListener`。

## <span id="onTaskEnd"> onTaskEnd 回调 { #ontaskend-callback }

```scala
onTaskEnd(
  taskEnd: SparkListenerTaskEnd): Unit
```

`onTaskEnd`……FIXME

`onTaskEnd` 是 [SparkListener](SparkListener.md#onTaskEnd) 抽象的一部分。

## <span id="onStageCompleted"> onStageCompleted 回调 { #onstagecompleted-callback }

```scala
onStageCompleted(
  stageComplete: SparkListenerStageCompleted): Unit
```

`onStageCompleted`……FIXME

`onStageCompleted` 是 [SparkListener](SparkListener.md#onStageCompleted) 抽象的一部分。

# AccumulatorV2 { #accumulatorv2 }

`AccumulatorV2[IN, OUT]` 是[累加器](#implementations)的[抽象](#contract)

`AccumulatorV2` 实现了 Java 的 [Serializable]({{ java.api }}/java/io/Serializable.html) 接口。

## 契约 { #contract }

### <span id="add"> 添加值 { #adding-value }

```scala
add(
  v: IN): Unit
```

把给定的值 `v` 累积（_加_）到该累加器

### <span id="copy"> 复制累加器 { #copying-accumulator }

```scala
copy(): AccumulatorV2[IN, OUT]
```

### <span id="isZero"> 是否为零值 { #is-zero-value }

```scala
isZero: Boolean
```

### <span id="merge"> 合并更新 { #merging-updates }

```scala
merge(
  other: AccumulatorV2[IN, OUT]): Unit
```

### <span id="reset"> 重置累加器 { #resetting-accumulator }

```scala
reset(): Unit
```

### <span id="value"> 值 { #value }

```scala
value: OUT
```

该累加器的当前值

以下情况会使用：

* 调用 `TaskRunner` 的 [collectAccumulatorsAndResetStatusOnFailure](../executor/TaskRunner.md#collectAccumulatorsAndResetStatusOnFailure) 时
* 调用 `AccumulatorSource` 的 [register](AccumulatorSource.md#register) 时
* 请求 `DAGScheduler` [更新累加器](../scheduler/DAGScheduler.md#updateAccumulators)时
* 调用 `TaskSchedulerImpl` 的 [executorHeartbeatReceived](../scheduler/TaskSchedulerImpl.md#executorHeartbeatReceived) 时
* 调用 `TaskSetManager` 的 [handleSuccessfulTask](../scheduler/TaskSetManager.md#handleSuccessfulTask) 时
* 调用 `JsonProtocol` 的 [taskEndReasonFromJson](../history-server/JsonProtocol.md#taskEndReasonFromJson) 时
* _其他_

## 实现 { #implementations }

* AggregatingAccumulator ([Spark SQL]({{ book.spark_sql }}/physical-operators/CollectMetricsExec/#accumulator))
* CollectionAccumulator
* DoubleAccumulator
* EventTimeStatsAccum ([Spark Structured Streaming]({{ book.structured_streaming }}/EventTimeStatsAccum))
* LongAccumulator
* SetAccumulator（Spark SQL）
* SQLMetric ([Spark SQL]({{ book.spark_sql }}/physical-operators/SQLMetric))

## <span id="toInfo"> 把该累加器转换为 AccumulableInfo { #converting-this-accumulator-to-accumulableinfo }

```scala
toInfo(
  update: Option[Any],
  value: Option[Any]): AccumulableInfo
```

`toInfo` 根据[名称](#name)（是否使用前缀 [internal.metrics](InternalAccumulator.md#METRICS_PREFIX)）判断该累加器是否为内部累加器，并据此创建 [AccumulableInfo](AccumulableInfo.md)。

以下情况会使用 `toInfo`：

* 调用 `TaskRunner` 的 [collectAccumulatorsAndResetStatusOnFailure](../executor/TaskRunner.md#collectAccumulatorsAndResetStatusOnFailure) 时
* 调用 `DAGScheduler` 的 [updateAccumulators](../scheduler/DAGScheduler.md#updateAccumulators) 时
* 调用 `TaskSchedulerImpl` 的 [executorHeartbeatReceived](../scheduler/TaskSchedulerImpl.md#executorHeartbeatReceived) 时
* 调用 `JsonProtocol` 的 [taskEndReasonFromJson](../history-server/JsonProtocol.md#taskEndReasonFromJson) 时
* 请求 `SQLAppStatusListener`（[Spark SQL]({{ book.spark_sql }}/SQLAppStatusListener/)）处理 `SparkListenerTaskEnd` 事件（`onTaskEnd`）时

## <span id="register"> 注册累加器 { #registering-accumulator }

```scala
register(
  sc: SparkContext,
  name: Option[String] = None,
  countFailedValues: Boolean = false): Unit
```

`register`……FIXME

以下情况会使用 `register`：

* 请求 `SparkContext` [注册累加器](../SparkContext.md#register)时
* 请求 `TaskMetrics` [注册任务累加器](../executor/TaskMetrics.md#register)时
* 从 `CollectMetricsExec`（[Spark SQL]({{ book.spark_sql }}/physical-operators/CollectMetricsExec/)）获取 `AggregatingAccumulator` 时
* 使用 `SQLMetrics`（[Spark SQL]({{ book.spark_sql }}/physical-operators/SQLMetric)）创建性能指标时

## <span id="writeReplace"> 序列化 AccumulatorV2 { #serializing-accumulatorv2 }

```scala
writeReplace(): Any
```

`writeReplace` 是 `Serializable`（[Java]({{ java.api }}/java/io/Serializable.html)）抽象的一部分，用于指定把对象写入流时使用的替代对象。

`writeReplace`……FIXME

## <span id="readObject"> 反序列化 AccumulatorV2 { #deserializing-accumulatorv2 }

```scala
readObject(
  in: ObjectInputStream): Unit
```

`readObject` 是 `Serializable`（[Java]({{ java.api }}/java/io/Serializable.html)）抽象的一部分，用于在反序列化时做特殊处理。

`readObject` 从给定的 `ObjectInputStream` 中读取 `AccumulatorV2` 的非静态、非 transient 字段。

如果内部标志 `atDriverSide` 已打开，`readObject` 会把它关闭（表示 `readObject` 在 executor 上执行）；否则打开内部标志 `atDriverSide`。

`readObject` 请求当前活动的 [TaskContext](../scheduler/TaskContext.md#get) [注册该累加器](../scheduler/TaskContext.md#registerAccumulator)。

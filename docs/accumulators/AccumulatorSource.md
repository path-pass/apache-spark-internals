# AccumulatorSource { #accumulatorsource }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`AccumulatorSource` 是一个指标源（[Source](../metrics/Source.md)），以 gauge 的形式报告累加器的当前值。

`AccumulatorSource` 的名称（`sourceName`）是 `AccumulatorSource`。

## 实现 { #implementations }

`AccumulatorSource` 只支持 Spark 内置的数值型累加器：

* <span id="LongAccumulatorSource"> `LongAccumulatorSource`（用于 `LongAccumulator`）
* <span id="DoubleAccumulatorSource"> `DoubleAccumulatorSource`（用于 `DoubleAccumulator`）

不支持 `CollectionAccumulator`，因为它的值是一个列表，不适合作为指标报告。

## 注册累加器 { #register }

```scala
register(
  sc: SparkContext,
  accumulators: Map[String, LongAccumulator]): Unit // LongAccumulatorSource
register(
  sc: SparkContext,
  accumulators: Map[String, DoubleAccumulator]): Unit // DoubleAccumulatorSource
```

`register` 为给定的每个累加器创建一个 gauge（以 `Map` 的键为指标名），然后把指标源注册到 [MetricsSystem](../metrics/MetricsSystem.md)。

`register` 是公共 API，由用户代码调用。累加器的全局汇总值由 driver 维护，因此只有 driver 会报告这些指标。

## 演示 { #demo }

```scala
import org.apache.spark.metrics.source.LongAccumulatorSource

val counter = sc.longAccumulator("counter")
LongAccumulatorSource.register(sc, Map("counter" -> counter))
```

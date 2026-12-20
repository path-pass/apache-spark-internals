# AccumulableInfo { #accumulableinfo }

`AccumulableInfo` 表示对 [AccumulatorV2](AccumulatorV2.md) 的一次更新。

每次 executor 心跳或任务结束时，`AccumulableInfo` 用于把累加器更新从 executor 传给 driver。

## 创建实例 { #creating-instance }

创建 `AccumulableInfo` 需要以下参数：

* <span id="id"> 累加器 ID
* <span id="name"> 名称
* <span id="update"> 部分更新
* <span id="value"> 部分值
* [internal](#internal) 标志
* <span id="countFailedValues"> `countFailedValues` 标志
* <span id="metadata"> 元数据（默认值：`None`）

以下情况会创建 `AccumulableInfo`：

* 请求 `AccumulatorV2` [把自身转换为 AccumulableInfo](AccumulatorV2.md#toInfo)时
* 调用 `JsonProtocol` 的 [accumulableInfoFromJson](../history-server/JsonProtocol.md#accumulableInfoFromJson) 时
* 请求 `SQLMetric`（[Spark SQL]({{ book.spark_sql }}/physical-operators/SQLMetric)）把自身转换为 `AccumulableInfo` 时

## <span id="internal"> internal 标志 { #internal-flag }

```scala
internal: Boolean
```

[创建](#creating-instance) `AccumulableInfo` 时会传入 `internal` 标志。

`internal` 标志表示该累加器是否为内部累加器。

以下情况会使用 `internal`：

* 从 `LiveEntityHelpers` 获取 `newAccumulatorInfos` 时
* 调用 `JsonProtocol` 的 [accumulableInfoToJson](../history-server/JsonProtocol.md#accumulableInfoToJson) 时

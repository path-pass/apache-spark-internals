# InternalAccumulator { #internalaccumulator }

`InternalAccumulator` 是一个工具，包含内部累加器的字段名。

## <span id="METRICS_PREFIX"> internal.metrics 前缀 { #internalmetrics-prefix }

`internal.metrics.` 是内部指标的前缀，带此前缀的指标不应显示在 web UI 中。

以下情况会使用 `internal.metrics.`：

* 请求 `AccumulatorV2` [把自身转换为 AccumulableInfo](AccumulatorV2.md#toInfo) 以及调用其 [writeReplace](AccumulatorV2.md#writeReplace) 时
* 调用 `JsonProtocol` 的 [accumValueToJson](../history-server/JsonProtocol.md#accumValueToJson) 和 [accumValueFromJson](../history-server/JsonProtocol.md#accumValueFromJson) 时

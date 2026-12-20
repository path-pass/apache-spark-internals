# JvmSource { #jvmsource }

`JvmSource` 是一种[指标源](Source.md)。

<span id="sourceName">
该源的名称是 **jvm**。

`JvmSource` 注册以下 Codahale 内置指标：

* `GarbageCollectorMetricSet`
* `MemoryUsageGaugeSet`
* `BufferPoolMetricSet`

其中有一个指标 **total.committed**（来自 `MemoryUsageGaugeSet`），描述堆内存和非堆内存当前的使用情况。

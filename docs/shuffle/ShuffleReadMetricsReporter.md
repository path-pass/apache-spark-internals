# ShuffleReadMetricsReporter { #shufflereadmetricsreporter }

`ShuffleReadMetricsReporter` 是对[报告器](#implementations)的抽象，这些报告器可以分别跟踪每个 shuffle 的以下 **Shuffle 读取指标**：

Shuffle 读取指标 | 使用时机
-|-
 已损坏的合并数据块分片数（Corrupt Merged Block Chunks）| FIXME
 拉取等待时间（Fetch Wait Time）| FIXME
 拉取的本地数据块数（Local Blocks Fetched）| FIXME
 从本地读取的字节数（Local Bytes Read）| FIXME
 从本地拉取的合并数据块数（Merged Local Blocks Fetched）| FIXME
 从本地合并数据中读取的字节数（Merged Local Bytes Read）| FIXME
 从本地拉取的合并数据分片数（Merged Local Chunks Fetched）| FIXME
 拉取合并数据时的回退次数（Merged Fetch Fallback Count）| FIXME
 从远程拉取的合并数据块数（Merged Remote Blocks Fetched）| FIXME
 从远程拉取的合并数据分片数（Merged Remote Chunks Fetched）| FIXME
 从远程合并数据中读取的字节数（Merged Remote Bytes Read）| FIXME
 远程合并数据请求耗时（Merged Remote Requests Duration）| FIXME
 拉取的远程数据块数（Remote Blocks Fetched）| [ShuffleBlockFetcherIterator](../storage/ShuffleBlockFetcherIterator.md#shuffleRemoteMetricsUpdate) 处理 [ShuffleBlockChunkId](../storage/BlockId.md#ShuffleBlockChunkId) 时
 从远程读取的字节数（Remote Bytes Read）| FIXME
 从远程读取并写入磁盘的字节数（Remote Bytes Read To Disk）| FIXME
 远程请求耗时（Remote Requests Duration）| FIXME
 读取的记录总数（Total Records Read）| FIXME

`ShuffleReadMetricsReporter` 用于创建以下对象：

* [BlockStoreShuffleReader](BlockStoreShuffleReader.md#readMetrics)
* `PushBasedFetchHelper`
* [ShuffleBlockFetcherIterator](../storage/ShuffleBlockFetcherIterator.md#shuffleMetrics)

## 实现 { #implementations }

* `TempShuffleReadMetrics`

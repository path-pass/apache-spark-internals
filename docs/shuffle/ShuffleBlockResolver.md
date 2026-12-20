# ShuffleBlockResolver { #ShuffleBlockResolver }

*ShuffleBlockResolver* 是对 [shuffle 数据块解析器](#implementations)的[抽象](#contract)，[BlockManager](../storage/BlockManager.md) 用它根据逻辑 shuffle 数据块标识符（即 map、reduce 和 shuffle）[获取 shuffle 数据块的数据](#getBlockData)。

!!! note

    shuffle 数据块的数据文件通常称为 *map 输出文件*。

<span id="implementations"></span>

!!! note

    [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md) 是 Apache Spark 中默认且唯一已知的 ShuffleBlockResolver。

<span id="contract"></span>

**ShuffleBlockResolver 契约**

<table markdown="1">
<tr markdown="1">
<th markdown="span">方法</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

getBlockData

</td>
<td markdown="block">

<span id="getBlockData"></span>

```scala
getBlockData(
  blockId: ShuffleBlockId): ManagedBuffer
```

以 `ManagedBuffer` 的形式获取给定[数据块](../storage/BlockId.md#ShuffleBlockId)的数据（该数据块由 `shuffleId`、`mapId` 和 `reduceId` 组成的元组标识）。

请求 `BlockManager` 获取[本地 block manager 中的数据块内容](../storage/BlockManager.md#getLocalBytes)和[数据块内容](../storage/BlockManager.md#getBlockData)时会使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

stop

</td>
<td markdown="block">

<span id="stop"></span>

```scala
stop(): Unit
```

停止 `ShuffleBlockResolver`

调用 `SortShuffleManager` 的 [stop](SortShuffleManager.md#stop) 时会使用

</td>
</tr>
</table>

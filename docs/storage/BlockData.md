# BlockData

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

*BlockData* 是对[数据块存储方式](#implementations)的[抽象](#contract)，提供多种读取底层数据的方法。

用完数据块后，调用者应执行 [dispose](#dispose)。

## 契约 { #contract }

### 读取数据 { #reading }

方法 | 返回类型 | 说明
-----|----------|-----
<span id="toInputStream"> `toInputStream` | `InputStream` | 以输入流的形式读取
<span id="toNetty"> `toNetty` | `Object` | 适合 Netty 传输的包装对象
<span id="toNettyForSsl"> `toNettyForSsl` | `Object` | 启用 SSL 时，适合 Netty 传输的包装对象
<span id="toChunkedByteBuffer"> `toChunkedByteBuffer` | `ChunkedByteBuffer` | 使用给定的分配函数，把数据复制到分块的字节缓冲区
<span id="toByteBuffer"> `toByteBuffer` | `ByteBuffer` | 以单个字节缓冲区的形式读取

### size { #size }

```scala
size: Long
```

数据块的大小（字节数）

### dispose { #dispose }

```scala
dispose(): Unit
```

释放数据块占用的资源

## 实现 { #implementations }

* <span id="ByteBufferBlockData"> `ByteBufferBlockData`：数据在内存中（`ChunkedByteBuffer`）。只有创建时启用了 `shouldDispose` 标志，[dispose](#dispose) 才会释放缓冲区
* <span id="DiskBlockData"> `DiskBlockData`：数据在磁盘文件中，未加密
* <span id="EncryptedBlockData"> `EncryptedBlockData`：数据在磁盘文件中，已加密。加密的数据块不能做内存映射，读取时需要解密

[DiskStore](DiskStore.md) 读取数据块时，根据是否启用了 I/O 加密，返回 `EncryptedBlockData` 或 `DiskBlockData`。

以下情况会使用 `BlockData`：

* [BlockManager](BlockManager.md) 从本地读取序列化形式的数据块时（`getLocalBytes`）
* [BlockManager](BlockManager.md) 从磁盘读取数据块并反序列化时（`getLocalValues`）
* [BlockManager](BlockManager.md) 把数据块复制到其他节点时
* [TorrentBroadcast](../broadcast-variables/TorrentBroadcast.md) 读取广播变量的数据块时（`readBlocks`）

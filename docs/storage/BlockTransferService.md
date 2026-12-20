# BlockTransferService { #blocktransferservice }

`BlockTransferService` 是 [BlockStoreClient](BlockStoreClient.md) 抽象的[扩展](#contract)，面向能够同步或异步地[拉取](#fetchBlocks)和[上传](#uploadBlock)数据块的 [shuffle 客户端](#implementations)。

`BlockTransferService` 是一种网络服务，通过[主机名](#hostName)和[端口](#port)访问。

`BlockTransferService` 由 [SPARK-3019 Pluggable block transfer interface (BlockTransferService)](https://issues.apache.org/jira/browse/SPARK-3019) 引入。

## 契约 { #contract }

### <span id="hostName"> 主机名 { #host-name }

```scala
hostName: String
```

该服务监听的主机名

以下情况会使用：

* 调用 `BlockManager` 的 [initialize](BlockManager.md#initialize) 时

### <span id="init"> 初始化 { #initializing }

```scala
init(
  blockDataManager: BlockDataManager): Unit
```

以下情况会使用：

* 调用 `BlockManager` 的 [initialize](BlockManager.md#initialize) 时

### <span id="port"> 端口 { #port }

```scala
port: Int
```

以下情况会使用：

* 调用 `BlockManager` 的 [initialize](BlockManager.md#initialize) 时

### <span id="uploadBlock"> 异步上传数据块 { #uploading-block-asynchronously }

```scala
uploadBlock(
  hostname: String,
  port: Int,
  execId: String,
  blockId: BlockId,
  blockData: ManagedBuffer,
  level: StorageLevel,
  classTag: ClassTag[_]): Future[Unit]
```

以下情况会使用：

* 调用 `BlockTransferService` 的 [uploadBlockSync](#uploadBlockSync) 时

## 实现 { #implementations }

* [NettyBlockTransferService](NettyBlockTransferService.md)

## <span id="uploadBlockSync"> 同步上传数据块 { #uploading-block-synchronously }

```scala
uploadBlockSync(
  hostname: String,
  port: Int,
  execId: String,
  blockId: BlockId,
  blockData: ManagedBuffer,
  level: StorageLevel,
  classTag: ClassTag[_]): Unit
```

`uploadBlockSync` 执行 [uploadBlock](#uploadBlock)，并等待其完成。

以下情况会使用 `uploadBlockSync`：

* 调用 `BlockManager` 的 [replicate](BlockManager.md#replicate) 时
* 调用 `ShuffleMigrationRunnable` 的 [run](ShuffleMigrationRunnable.md#run) 时

# DiskBlockManager { #diskblockmanager }

`DiskBlockManager` 为 [BlockManager](BlockManager.md#diskBlockManager) 管理逻辑数据块与其在磁盘上的物理位置之间的逻辑映射。

![DiskBlockManager 与 BlockManager](../images/storage/DiskBlockManager-BlockManager.png)

默认情况下，一个数据块映射到一个文件，文件名由 [BlockId](BlockId.md) 给出。不过，也可以让一个数据块只映射到文件的一个片段。

数据块文件按哈希分布在各[本地目录](#localDirs)中。

创建 [DiskStore](DiskStore.md) 时会使用 `DiskBlockManager`。

## 创建实例 { #creating-instance }

创建 `DiskBlockManager` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="deleteFilesOnStop"> `deleteFilesOnStop` 标志

创建时，`DiskBlockManager` 会[创建用于数据块存储的本地目录](#localDirs)，并初始化内部集合 [subDirs](#subDirs)，用于存放各本地目录的锁。

`DiskBlockManager` 执行 [createLocalDirsForMergedShuffleBlocks](#createLocalDirsForMergedShuffleBlocks)。

最后，`DiskBlockManager` [注册一个关闭钩子](#addShutdownHook)，用于清理数据块的本地目录。

`DiskBlockManager` 是为 [BlockManager](BlockManager.md#diskBlockManager) 创建的。

### <span id="createLocalDirsForMergedShuffleBlocks"> createLocalDirsForMergedShuffleBlocks { #createlocaldirsformergedshuffleblocks }

```scala
createLocalDirsForMergedShuffleBlocks(): Unit
```

如果 [isPushBasedShuffleEnabled](../Utils.md#isPushBasedShuffleEnabled) 返回 `false`，`createLocalDirsForMergedShuffleBlocks` 不做任何操作。该功能仅适用于 YARN 模式。

`createLocalDirsForMergedShuffleBlocks`……FIXME

## 访问 DiskBlockManager { #accessing-diskblockmanager }

可以通过 [SparkEnv](../SparkEnv.md) 获取 `DiskBlockManager`。

```scala
org.apache.spark.SparkEnv.get.blockManager.diskBlockManager
```

## <span id="localDirs"> 用于数据块存储的本地目录 { #local-directories-for-block-storage }

[创建](#creating-instance)时，`DiskBlockManager` 会[在每个本地根目录下创建 blockmgr 目录](#createLocalDirs)。

`DiskBlockManager` 使用内部注册表 `localDirs` 记录所有 `blockmgr` 目录。

`DiskBlockManager` 要求至少有一个本地目录，否则会记录如下 ERROR 日志，并以退出码 53 退出 JVM：

```text
Failed to create any local dir.
```

以下情况会使用 `localDirs`：

* 创建 `DiskBlockManager`（同时创建 [localDirsString](#localDirsString) 和 [subDirs](#subDirs)）、请求它[在本地子目录中查找文件](#getFile)，或调用其 [doStop](#doStop) 时
* 请求 `BlockManager` [向外部 shuffle 服务器注册](BlockManager.md#registerWithExternalShuffleServer)时
* 调用 `BasePythonRunner`（PySpark）的 `compute` 时

### <span id="localDirsString"> localDirsString { #localdirsstring }

`DiskBlockManager` 使用内部注册表 `localDirsString` 记录各[本地 blockmgr 目录](#localDirs)的路径。

调用 `BlockManager` 的 [getLocalDiskDirs](BlockManager.md#getLocalDiskDirs) 时，`BlockManager` 会使用 `localDirsString`。

### <span id="createLocalDirs"> 在每个本地根目录下创建 blockmgr 目录 { #creating-blockmgr-directory-in-every-local-root-directory }

```scala
createLocalDirs(
  conf: SparkConf): Array[File]
```

`createLocalDirs` 创建用于存储数据块内容的 `blockmgr` 本地目录。

---

`createLocalDirs` 在每个[本地存储根目录](../Utils.md#getConfiguredLocalDirs)下创建一个 `blockmgr-[randomUUID]` 目录，并记录如下 INFO 日志：

```text
Created local directory at [localDir]
```

---

如果出现异常，`createLocalDirs` 会记录如下 ERROR 日志，并忽略该目录：

```text
Failed to create local dir in [rootDir]. Ignoring this directory.
```

## <span id="subDirs"><span id="subDirsPerLocalDir"> 本地数据块存储目录的文件锁 { #file-locks-for-local-block-store-directories }

```scala
subDirs: Array[Array[File]]
```

`subDirs` 是用于查找各[本地数据块目录](#localDirs)的文件锁的表，第一维对应本地目录，第二维对应锁。

数据块子目录的数量由配置属性 [spark.diskStore.subDirectories](../configuration-properties.md#spark.diskStore.subDirectories) 控制。

`subDirs(dirId)(subDirId)` 用于访问本地目录 `dirId` 中的子目录 `subDirId`。

以下情况会使用 `subDirs`：

* 从 `DiskBlockManager` 获取[数据块文件](#getFile)和[所有数据块文件](#getAllFiles)时

## <span id="getFile"> 查找数据块文件（并创建父目录） { #finding-block-file-and-creating-parent-directories }

```scala
getFile(
  blockId: BlockId): File
getFile(
  filename: String): File
```

`getFile` 计算输入的 [BlockId](BlockId.md) 所对应的文件名的哈希值，用于确定父目录和子目录的名称。

如果子目录还不存在，`getFile` 会创建它。

以下情况会使用 `getFile`：

* 调用 `DiskBlockManager` 的 [containsBlock](#containsBlock)、[createTempLocalBlock](#createTempLocalBlock)、[createTempShuffleBlock](#createTempShuffleBlock) 时

* 调用 `DiskStore` 的 [getBytes](DiskStore.md#getBytes)、[remove](DiskStore.md#remove)、[contains](DiskStore.md#contains) 和 [put](DiskStore.md#put) 时

* 调用 `IndexShuffleBlockResolver` 的 [getDataFile](../shuffle/IndexShuffleBlockResolver.md#getDataFile) 和 [getIndexFile](../shuffle/IndexShuffleBlockResolver.md#getIndexFile) 时

## <span id="createTempShuffleBlock"> createTempShuffleBlock { #createtempshuffleblock }

```scala
createTempShuffleBlock(): (TempShuffleBlockId, File)
```

`createTempShuffleBlock` 创建一个临时的 `TempShuffleBlockId` 数据块。

`createTempShuffleBlock`……FIXME

## <span id="addShutdownHook"> 注册关闭钩子 { #registering-shutdown-hook }

```scala
addShutdownHook(): AnyRef
```

`addShutdownHook` 注册一个关闭钩子，在关闭时执行 [doStop](#doStop)。

执行时，会记录如下 DEBUG 日志：

```text
Adding shutdown hook
```

`addShutdownHook` 添加的关闭钩子会记录如下 INFO 日志，并执行 [doStop](#doStop)：

```text
Shutdown hook called
```

## <span id="getYarnLocalDirs"> 获取 YARN 中的可写目录 { #getting-writable-directories-in-yarn }

```scala
getYarnLocalDirs(
  conf: SparkConf): String
```

`getYarnLocalDirs` 通过 [SparkConf](../SparkConf.md) 实例 `conf` 读取环境变量 `LOCAL_DIRS`，其中是用逗号分隔的本地目录。这些目录已经创建好并做了安全设置，只有该用户可以访问。

如果没有设置环境变量 `LOCAL_DIRS`，`getYarnLocalDirs` 会抛出 `Exception`：

```text
Yarn Local dirs can't be empty
```

## <span id="isRunningInYarnContainer"> 检查 Spark 是否运行在 YARN 上 { #checking-whether-spark-runs-on-yarn }

```scala
isRunningInYarnContainer(
  conf: SparkConf): Boolean
```

`isRunningInYarnContainer` 通过 [SparkConf](../SparkConf.md) 实例 `conf` 读取 Hadoop YARN 的环境变量 [CONTAINER_ID]({{ hadoop.docs }}/hadoop-yarn/hadoop-yarn-api/apidocs/org/apache/hadoop/yarn/api/ApplicationConstants.Environment.html#CONTAINER_ID)，以判断 Spark 是否运行在 YARN 容器中。该环境变量由 YARN NodeManager 导出。

## <span id="getAllBlocks"> 从磁盘上的文件中获取所有数据块 { #getting-all-blocks-from-files-stored-on-disk }

```scala
getAllBlocks(): Seq[BlockId]
```

`getAllBlocks` 获取存储在磁盘上的所有数据块。

在内部，`getAllBlocks` 取得[数据块文件](#getAllFiles)，并以 `BlockId` 的形式返回它们的名称。

请求 `BlockManager` [按给定过滤器查找现有数据块的 ID](BlockManager.md#getMatchingBlockIds)时，会使用 `getAllBlocks`。

### <span id="getAllFiles"> 所有数据块文件 { #all-block-files }

```scala
getAllFiles(): Seq[File]
```

`getAllFiles` 借助注册表 [subDirs](#subDirs)，列出该磁盘管理器当前存储在磁盘各目录中的所有文件。

## <span id="stop"> 停止 { #stopping }

```scala
stop(): Unit
```

`stop`……FIXME

调用 `BlockManager` 的 [stop](BlockManager.md#stop) 时，会使用 `stop`。

## <span id="doStop"> 停止 DiskBlockManager（移除数据块的本地目录） { #stopping-diskblockmanager-removing-local-directories-for-blocks }

```scala
doStop(): Unit
```

`doStop` 递归删除本地目录。只有启用了构造参数 `deleteFilesOnStop`，且父目录没有登记为 JVM 关闭时的清理对象时，才会这样做。

以下情况会使用 `doStop`：

* 请求 `DiskBlockManager` [关闭](#addShutdownHook)或调用其 [stop](#stop) 时

## 演示 { #demo }

[演示：DiskBlockManager 与数据块内容](../demo/diskblockmanager-and-block-data.md)

## 日志 { #logging }

为 `org.apache.spark.storage.DiskBlockManager` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.storage.DiskBlockManager=ALL
```

参见[日志](../spark-logging.md)。

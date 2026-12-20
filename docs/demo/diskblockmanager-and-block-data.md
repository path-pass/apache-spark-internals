---
hide:
  - navigation
---

# 演示：DiskBlockManager 与数据块内容 { #demo-diskblockmanager-and-block-data }

本演示展示 Spark 如何把数据块存储在本地磁盘上（用到的服务包括 [DiskBlockManager](../storage/DiskBlockManager.md) 和 [DiskStore](../storage/DiskStore.md)）。

## 配置本地目录 { #configure-local-directories }

Spark 用配置属性 [spark.local.dir](../configuration-properties.md#spark.local.dir) 指定一个或多个存储数据块的本地目录。

启动 `spark-shell`，并把该属性设为你选择的目录（比如 `local-dirs`）。只用一个目录，便于观察。

```text
$SPARK_HOME/bin/spark-shell --conf spark.local.dir=local-dirs
```

启动后，Spark 会创建相应的目录结构。我们关注的是目录 `blockmgr-[uuid]`。

## “创建”数据块 { #create-data-blocks }

执行以下 Spark 应用程序，强制把数据持久化（*缓存*）到磁盘。

```text
import org.apache.spark.storage.StorageLevel
spark.range(2).persist(StorageLevel.DISK_ONLY).count
```

## 观察数据块文件 { #observe-block-files }

### 命令行 { #command-line }

进入目录 `blockmgr-[uuid]`，观察其中的数据块文件。应该会有几个。你知道有多少个，以及为什么吗？

```text
$ tree local-dirs/blockmgr-b7167b5a-ae8d-404b-8de2-1a0fb101fe00/
local-dirs/blockmgr-b7167b5a-ae8d-404b-8de2-1a0fb101fe00/
├── 00
├── 04
│   └── shuffle_0_8_0.data
├── 06
├── 08
│   └── shuffle_0_8_0.index
...
├── 37
│   └── shuffle_0_7_0.index
├── 38
│   └── shuffle_0_4_0.data
├── 39
│   └── shuffle_0_9_0.index
└── 3a
    └── shuffle_0_6_0.data

47 directories, 48 files
```

### DiskBlockManager { #diskblockmanager }

这些文件由 [DiskBlockManager](../storage/DiskBlockManager.md) 管理，也可以通过它访问所有文件。

```scala
import org.apache.spark.SparkEnv
SparkEnv.get.blockManager.diskBlockManager.getAllFiles()
```

## 使用 Web UI { #use-web-ui }

打开 <http://localhost:4040>，切换到 Storage 标签页（位于 <http://localhost:4040/storage/>），页面中会出现一个已缓存的 RDD。

![Web UI 中的 Storage 标签页](../images/storage/demo-DiskBlockManager-and-Block-Data-webui-storage.png)

点击 RDD Name 列中的链接，查看相关信息。

## 启用日志 { #enable-logging }

为 logger [org.apache.spark.storage.DiskStore](../storage/DiskStore.md#logging) 和 [org.apache.spark.storage.DiskBlockManager](../storage/DiskBlockManager.md#logging) 启用 ALL 日志级别，可以更深入地了解数据块存储的内部机制。

```text
log4j.logger.org.apache.spark.storage.DiskBlockManager=ALL
log4j.logger.org.apache.spark.storage.DiskStore=ALL
```

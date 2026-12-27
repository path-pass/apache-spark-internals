# ExecutorDiskUtils { #executordiskutils }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`ExecutorDiskUtils` 是一个 Java 工具类（位于 `common/network-shuffle` 模块），用于计算数据块文件在 executor 本地目录中的路径。

## getFilePath { #getFilePath }

```java
String getFilePath(
  String[] localDirs,
  int subDirsPerLocalDir,
  String filename)
```

`getFilePath` 计算给定文件名的非负哈希值，并据此选出：

1. 本地目录：哈希值对 `localDirs` 的数量取余
2. 子目录：哈希值除以 `localDirs` 的数量，再对 `subDirsPerLocalDir` 取余，结果格式化为两位十六进制数（例如 `0a`）

最终路径为 `[本地目录]/[子目录]/[filename]`。该算法必须与 [DiskBlockManager](../storage/DiskBlockManager.md) 的 `getFile` 保持一致，这样其他进程（例如外部 shuffle 服务）才能找到 executor 写入的文件。

`getFilePath` 会对返回的路径字符串执行 `intern`，避免大量重复字符串占用内存。

以下情况会使用 `getFilePath`：

* [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md) 在指定的目录中查找数据文件、索引文件和校验和文件时
* [DiskBlockManager](../storage/DiskBlockManager.md) 查找合并后的 shuffle 文件时
* [BlockManager](../storage/BlockManager.md) 从同一主机上其他 executor 的本地目录读取数据块时
* 外部 shuffle 服务的 `ExternalShuffleBlockResolver` 和 `RemoteBlockPushResolver` 定位文件时

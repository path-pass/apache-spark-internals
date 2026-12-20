# LevelDB { #leveldb }

`LevelDB` 是供 [FsHistoryProvider](../history-server/FsHistoryProvider.md) 使用的 [KVStore](KVStore.md)。

## 创建实例 { #creating-instance }

创建 `LevelDB` 需要以下参数：

* <span id="path"> 路径
* <span id="serializer"> `KVStoreSerializer`

以下情况会创建 `LevelDB`：

* 调用 `KVUtils` 的 `open` 方法打开 LevelDB 存储时

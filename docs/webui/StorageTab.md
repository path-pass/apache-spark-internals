# StorageTab { #storagetab }

`StorageTab` 是一种 [SparkUITab](SparkUITab.md)，其 [URL 前缀](SparkUITab.md#prefix)为 `storage`。

![Web UI 中的 Storage 标签页](../images/webui/spark-webui-storage.png)

## 创建实例 { #creating-instance }

创建 `StorageTab` 需要以下参数：

* <span id="parent"> 父 [SparkUI](SparkUI.md)
* <span id="store"> [AppStatusStore](../status/AppStatusStore.md)

以下情况会创建 `StorageTab`：

* 调用 `SparkUI` 的 [initialize](SparkUI.md#initialize) 时

## 页面 { #pages }

[创建](#creating-instance)时，`StorageTab` 会[挂载](WebUITab.md#attachPage)以下页面，并在创建这些页面时传入对 `StorageTab` 自身和 [AppStatusStore](#store) 的引用：

* [StoragePage](StoragePage.md)
* [RDDPage](RDDPage.md)

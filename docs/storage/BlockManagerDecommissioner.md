# BlockManagerDecommissioner { #blockmanagerdecommissioner }

`BlockManagerDecommissioner` 是 [BlockManager](BlockManager.md#decommissioner) 使用的下线流程。

## 创建实例 { #creating-instance }

创建 `BlockManagerDecommissioner` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="bm"> [BlockManager](BlockManager.md)

以下情况会创建 `BlockManagerDecommissioner`：

* 调用 `BlockManager` 的 [decommissionSelf](BlockManager.md#decommissionSelf) 时

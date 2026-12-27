# ExecutorShuffleInfo { #executorshuffleinfo }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`ExecutorShuffleInfo` 包含定位一个 executor 的 shuffle 文件所需的全部配置。executor 用它向外部 shuffle 服务注册。

## 创建实例 { #creating-instance }

创建 `ExecutorShuffleInfo` 需要以下参数：

* <span id="localDirs"> executor 存放 shuffle 文件的本地目录
* <span id="subDirsPerLocalDir"> 每个本地目录中的子目录数
* <span id="shuffleManager"> [ShuffleManager](../shuffle/ShuffleManager.md) 的类名

启用基于推送的 shuffle 时，`shuffleManager` 中还包含合并目录等元信息（JSON 格式）：

```text
[类名]:{"mergeDir":"merge_manager_1","attemptId":"1"}
```

只有存在应用程序尝试 ID 时，才包含 `attemptId`。

以下情况会创建 `ExecutorShuffleInfo`：

* [BlockManager](../storage/BlockManager.md) 向本地的外部 shuffle 服务注册 executor 时
* 外部 shuffle 服务解码 `RegisterExecutor` 消息时
* 外部 shuffle 服务从数据库重新加载已注册的 executor 时（`reloadRegisteredExecutors`）

## 使用者 { #usage }

外部 shuffle 服务收到注册信息后，交给以下组件：

* [ExternalShuffleBlockResolver](ExternalShuffleBlockResolver.md)：保存每个 executor 的 `ExecutorShuffleInfo`，用来定位 shuffle 文件
* `MergedShuffleFileManager`：从中取得合并目录（基于推送的 shuffle）

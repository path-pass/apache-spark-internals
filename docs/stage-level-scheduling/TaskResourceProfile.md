# TaskResourceProfile { #taskresourceprofile }

`TaskResourceProfile` 是一种 [ResourceProfile](ResourceProfile.md)。

## 创建实例 { #creating-instance }

创建 `TaskResourceProfile` 需要以下参数：

* <span id="taskResources"> [任务资源](ResourceProfile.md#taskResources)

以下情况会创建 `TaskResourceProfile`：

* 请求 `ResourceProfileBuilder` [构建 ResourceProfile](ResourceProfileBuilder.md#build) 时
* 请求 `DAGScheduler` [合并 ResourceProfile](../scheduler/DAGScheduler.md#mergeResourceProfiles) 时

## getCustomExecutorResources { #getCustomExecutorResources }

??? note "ResourceProfile"

    ```scala
    getCustomExecutorResources(): Map[String, ExecutorResourceRequest]
    ```

    `getCustomExecutorResources` 是 [ResourceProfile](ResourceProfile.md#getCustomExecutorResources) 抽象的一部分。

`getCustomExecutorResources`……FIXME

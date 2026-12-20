# TaskLocation { #tasklocation }

TaskLocation 表示 RDD 分区的放置偏好，即提示应把 scheduler:Task.md[任务] 提交到哪个位置执行。

scheduler:DAGScheduler.md#cacheLocs[DAGScheduler] 跟踪 TaskLocation，用于 scheduler:DAGScheduler.md#submitMissingTasks[提交阶段中缺失的任务]。

可以通过任务的 scheduler:Task.md#preferredLocations[preferredLocations] 获取 TaskLocation。

[[host]]
每个 TaskLocation 都用主机名描述位置，但也可以使用其他与位置相关的元数据。

可以通过 SparkContext.md#getPreferredLocs[SparkContext.getPreferredLocs] 方法获取某个 RDD 中指定分区的 TaskLocation。

??? note "密封"
    `TaskLocation` 是 Scala 中的 `private[spark] sealed` 特质，因此 TaskLocation 特质的所有实现都在同一个 Scala 文件中。

== [[ExecutorCacheTaskLocation]] ExecutorCacheTaskLocation

ExecutorCacheTaskLocation 描述一个 <<host, 主机>> 和一个 executor。

ExecutorCacheTaskLocation 告诉调度器优先选择给定的 executor；如果无法选择该 executor，则优先考虑同一主机上的其他 executor。

== [[HDFSCacheTaskLocation]] HDFSCacheTaskLocation

HDFSCacheTaskLocation 描述一个由 HDFS 缓存的 <<host, 主机>>。

仅在获取 rdd:HadoopRDD.md#getPreferredLocations[HadoopRDD] 和 rdd:NewHadoopRDD.md#getPreferredLocations[NewHadoopRDD] 的放置偏好，即 _首选位置_ 时使用。

== [[HostTaskLocation]] HostTaskLocation

HostTaskLocation 只描述一个 <<host, 主机>>。

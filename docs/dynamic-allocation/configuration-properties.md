# Spark 配置属性 { #spark-configuration-properties }

## spark.dynamicAllocation { #sparkdynamicallocation }

### <span id="spark.dynamicAllocation.cachedExecutorIdleTimeout"><span id="DYN_ALLOCATION_CACHED_EXECUTOR_IDLE_TIMEOUT"> cachedExecutorIdleTimeout { #cachedexecutoridletimeout }

**spark.dynamicAllocation.cachedExecutorIdleTimeout**

缓存数据块的保留时长（单位秒）

默认值：Int 能表示的最大值

必须 >= `0`

以下情况会使用：

* [创建](ExecutorMonitor.md#storageTimeoutNs) `ExecutorMonitor` 时
* 调用 `RDD` 的 [localCheckpoint](../rdd/RDD.md#localCheckpoint) 时（仅用于打印一条 WARN 消息）

### <span id="spark.dynamicAllocation.enabled"><span id="DYN_ALLOCATION_ENABLED"> enabled { #enabled }

**spark.dynamicAllocation.enabled**

启用 [Executor 动态分配](index.md)

默认值：`false`

以下情况会使用：

* 从 `BarrierJobAllocationFailed` 获取 [ERROR_MESSAGE_RUN_BARRIER_WITH_DYN_ALLOCATION](../barrier-execution-mode/BarrierJobAllocationFailed.md#ERROR_MESSAGE_RUN_BARRIER_WITH_DYN_ALLOCATION) 时（用于报告）
* 调用 `RDD` 的 [localCheckpoint](../rdd/RDD.md#localCheckpoint) 时（用于报告）
* 调用 `SparkSubmitArguments` 的 [loadEnvironmentArguments](../tools/spark-submit/SparkSubmitArguments.md#loadEnvironmentArguments) 时（用于[校验](../tools/spark-submit/SparkSubmitArguments.md#validateSubmitArguments)）
* 调用 `Utils` 的 [isDynamicAllocationEnabled](../Utils.md#isDynamicAllocationEnabled) 时

### <span id="spark.dynamicAllocation.executorAllocationRatio"><span id="DYN_ALLOCATION_EXECUTOR_ALLOCATION_RATIO"> executorAllocationRatio { #executorallocationratio }

**spark.dynamicAllocation.executorAllocationRatio**

默认值：`1.0`

必须介于 `0`（不含）和 `1.0`（含）之间

以下情况会使用：

* [创建](ExecutorAllocationManager.md#executorAllocationRatio) `ExecutorAllocationManager` 时

### <span id="spark.dynamicAllocation.executorIdleTimeout"><span id="DYN_ALLOCATION_EXECUTOR_IDLE_TIMEOUT"> executorIdleTimeout { #executoridletimeout }

**spark.dynamicAllocation.executorIdleTimeout**

默认值：`60`

### <span id="spark.dynamicAllocation.initialExecutors"><span id="DYN_ALLOCATION_INITIAL_EXECUTORS"> initialExecutors { #initialexecutors }

**spark.dynamicAllocation.initialExecutors**

默认值：[spark.dynamicAllocation.minExecutors](#DYN_ALLOCATION_MIN_EXECUTORS)

### <span id="spark.dynamicAllocation.maxExecutors"><span id="DYN_ALLOCATION_MAX_EXECUTORS"> maxExecutors { #maxexecutors }

**spark.dynamicAllocation.maxExecutors**

默认值：`Int.MaxValue`

### <span id="spark.dynamicAllocation.minExecutors"><span id="DYN_ALLOCATION_MIN_EXECUTORS"> minExecutors { #minexecutors }

**spark.dynamicAllocation.minExecutors**

默认值：`0`

### <span id="spark.dynamicAllocation.schedulerBacklogTimeout"><span id="DYN_ALLOCATION_SCHEDULER_BACKLOG_TIMEOUT"> schedulerBacklogTimeout { #schedulerbacklogtimeout }

**spark.dynamicAllocation.schedulerBacklogTimeout**

（单位秒）

默认值：`1`

### <span id="spark.dynamicAllocation.shuffleTracking.enabled"><span id="DYN_ALLOCATION_SHUFFLE_TRACKING_ENABLED"> shuffleTracking.enabled { #shuffletrackingenabled }

**spark.dynamicAllocation.shuffleTracking.enabled**

默认值：`false`

以下情况会使用：

* [创建](ExecutorMonitor.md#shuffleTrackingEnabled) `ExecutorMonitor` 时

### <span id="spark.dynamicAllocation.shuffleTracking.timeout"><span id="DYN_ALLOCATION_SHUFFLE_TRACKING_TIMEOUT"> shuffleTracking.timeout { #shuffletrackingtimeout }

**spark.dynamicAllocation.shuffleTracking.timeout**

（单位毫秒）

默认值：Int 能表示的最大值

### <span id="spark.dynamicAllocation.sustainedSchedulerBacklogTimeout"><span id="DYN_ALLOCATION_SUSTAINED_SCHEDULER_BACKLOG_TIMEOUT"> sustainedSchedulerBacklogTimeout { #sustainedschedulerbacklogtimeout }

**spark.dynamicAllocation.sustainedSchedulerBacklogTimeout**

默认值：[spark.dynamicAllocation.schedulerBacklogTimeout](#DYN_ALLOCATION_SCHEDULER_BACKLOG_TIMEOUT)

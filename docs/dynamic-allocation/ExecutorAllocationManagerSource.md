# ExecutorAllocationManagerSource { #executorallocationmanagersource }

`ExecutorAllocationManagerSource` 是 [Executor 动态分配](index.md)的[指标源](../metrics/Source.md)。

## <span id="sourceName"> 指标源名称 { #source-name }

`ExecutorAllocationManagerSource` 以 **ExecutorAllocationManager** 为名注册。

## Gauge 指标 { #gauges }

### <span id="numberExecutorsToAdd"> numberExecutorsToAdd { #numberexecutorstoadd }

`executors/numberExecutorsToAdd`，对应 [numExecutorsToAdd](ExecutorAllocationManager.md#numExecutorsToAdd)

### <span id="numberExecutorsPendingToRemove"> numberExecutorsPendingToRemove { #numberexecutorspendingtoremove }

`executors/numberExecutorsPendingToRemove`，对应 [pendingRemovalCount](ExecutorMonitor.md#pendingRemovalCount)

### <span id="numberAllExecutors"> numberAllExecutors { #numberallexecutors }

`executors/numberAllExecutors`，对应 [executorCount](ExecutorMonitor.md#executorCount)

### <span id="numberTargetExecutors"> numberTargetExecutors { #numbertargetexecutors }

`executors/numberTargetExecutors`，对应 [numExecutorsTarget](ExecutorAllocationManager.md#numExecutorsTarget)

### <span id="numberMaxNeededExecutors"> numberMaxNeededExecutors { #numbermaxneededexecutors }

`executors/numberMaxNeededExecutors`，对应 [maxNumExecutorsNeeded](ExecutorAllocationManager.md#maxNumExecutorsNeeded)

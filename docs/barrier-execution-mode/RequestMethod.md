# RequestMethod

`RequestMethod` 表示 [RequestToSync](RequestToSync.md#requestMethod) 允许使用的请求方法。屏障任务通过 [BarrierTaskContext](BarrierTaskContext.md#runBarrier) 发送这类消息。

[ContextBarrierState](ContextBarrierState.md#requestMethods) 会记录同一次屏障同步中各任务使用的 `RequestMethod`，以确保这些任务都属于一次合法的屏障同步。在同一轮屏障同步中，所有任务都应调用同一种方法。

## BARRIER { #BARRIER }

表示执行的是 [BarrierTaskContext.barrier](BarrierTaskContext.md#barrier)

## ALL_GATHER { #ALL_GATHER }

表示执行的是 [BarrierTaskContext.allGather](BarrierTaskContext.md#allGather)

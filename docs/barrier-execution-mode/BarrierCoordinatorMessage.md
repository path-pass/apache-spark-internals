---
title: BarrierCoordinatorMessage
---

# BarrierCoordinatorMessage RPC 消息 { #barriercoordinatormessage-rpc-messages }

`BarrierCoordinatorMessage` 是 [RPC 消息](#implementations) 的抽象，任务可以通过 [BarrierTaskContext](BarrierTaskContext.md#runBarrier) 的算子发出这类消息，交由 [BarrierCoordinator](BarrierCoordinator.md) 处理。

`BarrierCoordinatorMessage` 实现了 `Serializable`（[Java]({{ java.api }}/java/io/Serializable.html)）（因此可以通过网络从 executor 发送到 driver）。

## 实现 { #implementations }

??? note "密封特质"
    `BarrierCoordinatorMessage` 是一个 Scala **密封特质（sealed trait）**，这意味着它的所有实现都位于同一个编译单元（单个文件）中。

    详见 [Scala Language Specification]({{ scala.spec }}/05-classes-and-objects.html#sealed)。

* [RequestToSync](RequestToSync.md)

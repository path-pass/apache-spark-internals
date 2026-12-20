# BlockManagerSource：BlockManager 的指标源 { #blockmanagersource-metrics-source-for-blockmanager }

`BlockManagerSource` 是 [BlockManager](BlockManager.md) 的[指标源](../metrics/Source.md)。

<span id="sourceName"></span>
创建 [SparkContext](../SparkContext.md) 时，`BlockManagerSource` 会以名称 **BlockManager** 注册。

<span id="metrics"></span>

**BlockManagerSource 的 Gauge 指标（按字母顺序）**

| 名称 | 类型 | 说明 |
|---|---|---|
| `disk.diskSpaceUsed_MB` | long | 从 `BlockManagerMaster` 获取每个 [BlockManager](BlockManager.md) 的[存储状态](BlockManagerMaster.md)，并对其已用磁盘空间（`diskUsed`）求和。 |
| `memory.maxMem_MB` | long | 从 `BlockManagerMaster` 获取每个 [BlockManager](BlockManager.md) 的[存储状态](BlockManagerMaster.md)，并对其内存上限（`maxMem`）求和。 |
| `memory.maxOffHeapMem_MB` | long | 从 `BlockManagerMaster` 获取每个 [BlockManager](BlockManager.md) 的[存储状态](BlockManagerMaster.md)，并对其剩余堆外内存（`maxOffHeapMem`）求和。 |
| `memory.maxOnHeapMem_MB` | long | 从 `BlockManagerMaster` 获取每个 [BlockManager](BlockManager.md) 的[存储状态](BlockManagerMaster.md)，并对其堆内剩余内存（`maxOnHeapMem`）求和。 |
| `memory.memUsed_MB` | long | 从 `BlockManagerMaster` 获取每个 [BlockManager](BlockManager.md) 的[存储状态](BlockManagerMaster.md)，并对其已用内存（`memUsed`）求和。 |
| `memory.offHeapMemUsed_MB` | long | 从 `BlockManagerMaster` 获取每个 [BlockManager](BlockManager.md) 的[存储状态](BlockManagerMaster.md)，并对其已用堆外内存（`offHeapMemUsed`）求和。 |
| `memory.onHeapMemUsed_MB` | long | 从 `BlockManagerMaster` 获取每个 [BlockManager](BlockManager.md) 的[存储状态](BlockManagerMaster.md)，并对其堆内已用内存（`onHeapMemUsed`）求和。 |
| `memory.remainingMem_MB` | long | 从 `BlockManagerMaster` 获取每个 [BlockManager](BlockManager.md) 的[存储状态](BlockManagerMaster.md)，并对其剩余内存（`memRemaining`）求和。 |
| `memory.remainingOffHeapMem_MB` | long | 从 `BlockManagerMaster` 获取每个 [BlockManager](BlockManager.md) 的[存储状态](BlockManagerMaster.md)，并对其剩余堆外内存（`offHeapMemRemaining`）求和。 |
| `memory.remainingOnHeapMem_MB` | long | 从 `BlockManagerMaster` 获取每个 [BlockManager](BlockManager.md) 的[存储状态](BlockManagerMaster.md)，并对其堆内剩余内存（`onHeapMemRemaining`）求和。 |

可以通过配置属性 [spark.ui.port](../webui/configuration-properties.md#spark.ui.port) 指定的 Web UI 端口访问 `BlockManagerSource` 的[指标](#metrics)。

```
$ http --follow http://localhost:4040/metrics/json \
    | jq '.gauges | keys | .[] | select(test(".driver.BlockManager"; "g"))'
"local-1528725411625.driver.BlockManager.disk.diskSpaceUsed_MB"
"local-1528725411625.driver.BlockManager.memory.maxMem_MB"
"local-1528725411625.driver.BlockManager.memory.maxOffHeapMem_MB"
"local-1528725411625.driver.BlockManager.memory.maxOnHeapMem_MB"
"local-1528725411625.driver.BlockManager.memory.memUsed_MB"
"local-1528725411625.driver.BlockManager.memory.offHeapMemUsed_MB"
"local-1528725411625.driver.BlockManager.memory.onHeapMemUsed_MB"
"local-1528725411625.driver.BlockManager.memory.remainingMem_MB"
"local-1528725411625.driver.BlockManager.memory.remainingOffHeapMem_MB"
"local-1528725411625.driver.BlockManager.memory.remainingOnHeapMem_MB"
```

<span id="creating-instance"></span>

<span id="blockManager"></span>
创建 `BlockManagerSource` 时会传入一个 [BlockManager](BlockManager.md)。

创建 [SparkContext](../SparkContext.md) 时，会创建 `BlockManagerSource`。

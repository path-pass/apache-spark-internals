# ReplayListenerBus { #replaylistenerbus }

`ReplayListenerBus` 是一种 [SparkListenerBus](../SparkListenerBus.md)，可以[重放 JSON 编码的 `SparkListenerEvent` 事件](#replay)。

[FsHistoryProvider](FsHistoryProvider.md) 会使用 `ReplayListenerBus`。

## <span id="replay"> 重放 JSON 编码的 SparkListenerEvent { #replaying-json-encoded-sparklistenerevents }

```scala
replay(
  logData: InputStream,
  sourceName: String,
  maybeTruncated: Boolean = false): Unit
```

`replay` 从 `logData` 中读取 JSON 编码的 SparkListener.md#SparkListenerEvent[SparkListenerEvent] 事件（每行一个事件），并把它们发布给所有已注册的 [SparkListenerInterface](../SparkListenerInterface.md)。

`replay` 使用 spark-history-server:JsonProtocol.md#sparkEventFromJson[`JsonProtocol` 把 JSON 编码的事件转换为 `SparkListenerEvent` 对象]。

NOTE: `replay` 使用 [json4s](http://json4s.org/) 库中的 *jackson* 解析 JSON 的 AST。

解析 JSON 事件出现异常时，日志中可能会出现如下 WARN 消息（针对最后一行），或者抛出 `JsonParseException`。

```
WARN Got JsonParseException from log file $sourceName at line [lineNumber], the file might not have finished writing cleanly.
```

其他任何非 IO 异常都会在日志中留下如下 ERROR 消息：

```
ERROR Exception parsing Spark event log: [sourceName]
ERROR Malformed line #[lineNumber]: [currentLine]
```

NOTE: 输入参数 `sourceName` 只用于消息中。

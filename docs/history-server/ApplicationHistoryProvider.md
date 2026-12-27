# ApplicationHistoryProvider { #applicationhistoryprovider }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`ApplicationHistoryProvider` 是[历史数据提供者](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### <span id="getApplicationInfo"> getApplicationInfo { #getapplicationinfo }

```scala
getApplicationInfo(
  appId: String): Option[ApplicationInfo]
```

以下情况会使用：

* 从 `HistoryServer` 获取某个应用程序的信息时（`getApplicationInfo`）
* `HistoryServer` 处理的 URL 中没有应用程序尝试 ID，需要确定最近一次尝试时

### <span id="getAppUI"> getAppUI { #getappui }

```scala
getAppUI(
  appId: String,
  attemptId: Option[String]): Option[LoadedAppUI]
```

与指定的应用程序 ID（`appId`）对应的 [SparkUI](../webui/SparkUI.md)

从 `HistoryServer` 获取 [Spark 应用程序的 UI](HistoryServer.md#getAppUI) 时使用

### <span id="getListing"> getListing { #getlisting }

```scala
getListing(): Iterator[ApplicationInfo]
```

从 `HistoryServer` 获取应用程序列表时使用（`getApplicationList`）

Spark 4.2.0 还提供重载方法 `getListing(max)(predicate)`，用于获取符合条件的应用程序（最多 `max` 个），由 `HistoryServer` 的 `getApplicationInfoList(max)(filter)` 使用

### <span id="onUIDetached"> onUIDetached { #onuidetached }

```scala
onUIDetached(
  appId: String,
  attemptId: Option[String],
  ui: SparkUI): Unit
```

`HistoryServer` 卸载某个应用程序的 UI 时使用（`detachSparkUI`）

### <span id="writeEventLogs"> writeEventLogs { #writeeventlogs }

```scala
writeEventLogs(
  appId: String,
  attemptId: Option[String],
  zipStream: ZipOutputStream): Unit
```

把事件写入流

调用 `HistoryServer` 的 `writeEventLogs` 时使用（通过 REST API 下载事件日志）

## 实现 { #implementations }

* [FsHistoryProvider](FsHistoryProvider.md)

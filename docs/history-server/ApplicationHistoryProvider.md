# ApplicationHistoryProvider { #applicationhistoryprovider }

`ApplicationHistoryProvider` 是[历史数据提供者](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### <span id="getApplicationInfo"> getApplicationInfo { #getapplicationinfo }

```scala
getApplicationInfo(
  appId: String): Option[ApplicationInfo]
```

以下情况会使用：……FIXME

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

以下情况会使用：……FIXME

### <span id="onUIDetached"> onUIDetached { #onuidetached }

```scala
onUIDetached(
  appId: String,
  attemptId: Option[String],
  ui: SparkUI): Unit
```

以下情况会使用：……FIXME

### <span id="writeEventLogs"> writeEventLogs { #writeeventlogs }

```scala
writeEventLogs(
  appId: String,
  attemptId: Option[String],
  zipStream: ZipOutputStream): Unit
```

把事件写入流

以下情况会使用：……FIXME

## 实现 { #implementations }

* [FsHistoryProvider](FsHistoryProvider.md)

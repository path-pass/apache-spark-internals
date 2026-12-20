# DownloadFileManager { #downloadfilemanager }

`DownloadFileManager` 是对[文件管理器](#implementations)的[抽象](#contract)，这些文件管理器可以执行 [createTempFile](#createTempFile) 和 [registerTempFileToClean](#registerTempFileToClean)。

## 契约 { #contract }

### <span id="createTempFile"> createTempFile { #createtempfile }

```java
DownloadFile createTempFile(
  TransportConf transportConf)
```

以下情况会使用：

* 创建 [OneForOneBlockFetcher](../storage/OneForOneBlockFetcher.md) 的 `DownloadCallback` 时

### <span id="registerTempFileToClean"> registerTempFileToClean { #registertempfiletoclean }

```java
boolean registerTempFileToClean(
  DownloadFile file)
```

以下情况会使用：

* 调用 [OneForOneBlockFetcher](../storage/OneForOneBlockFetcher.md) 中 `DownloadCallback` 的 `onComplete` 时

## 实现 { #implementations }

* RemoteBlockDownloadFileManager
* [ShuffleBlockFetcherIterator](../storage/ShuffleBlockFetcherIterator.md)

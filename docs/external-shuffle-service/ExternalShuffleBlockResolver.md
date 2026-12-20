# ExternalShuffleBlockResolver { #externalshuffleblockresolver }

`ExternalShuffleBlockResolver` 在 [Executor](../executor/Executor.md) 之外的进程中，负责把 shuffle [BlockId](../storage/BlockId.md) 转换为本地文件中的物理片段。

## 创建实例 { #creating-instance }

创建 `ExternalShuffleBlockResolver` 需要以下参数：

* <span id="conf"> [TransportConf](../network/TransportConf.md)
* <span id="registeredExecutorFile"> `registeredExecutor` 文件（Java [File]({{ java.api }}/java/io/File.html)）
* [目录清理 Executor](#directoryCleaner)

以下情况会创建 `ExternalShuffleBlockResolver`：

* [创建](ExternalBlockHandler.md#blockManager) `ExternalBlockHandler` 时

## <span id="executors"> Executor { #executors }

`ExternalShuffleBlockResolver` 使用一个以 `AppExecId` 为键、以 `ExecutorShuffleInfo` 为值的映射。

`ExternalShuffleBlockResolver` 可以从 [registeredExecutor 文件](#registeredExecutorFile)（重新）加载这个映射，也可以直接从空映射开始。

[注册 executor](#registerExecutor) 时会添加一条新映射。

## <span id="directoryCleaner"> 目录清理 Executor { #directory-cleaner-executor }

`ExternalShuffleBlockResolver` 可以接收一个 Java [Executor]({{ java.api }}/java/util/concurrent/Executor.html)，也可以使用一个只有单个工作线程的 executor(线程名前缀为 **spark-shuffle-directory-cleaner**）。

这个 `Executor` 用于调度一个线程，清理 [executor 的本地目录](#deleteExecutorDirs)，以及 [executor 本地目录中非 shuffle、非 RDD 的文件](#deleteNonShuffleServiceServedFiles)。

## <span id="rddFetchEnabled"> spark.shuffle.service.fetch.rdd.enabled { #sparkshuffleservicefetchrddenabled }

`ExternalShuffleBlockResolver` 根据配置属性 [spark.shuffle.service.fetch.rdd.enabled](configuration-properties.md#spark.shuffle.service.fetch.rdd.enabled) [控制是否删除缓存的 RDD 文件](#deleteNonShuffleServiceServedFiles)（以及 shuffle 输出文件）。

## <span id="registerExecutor"> 注册 Executor { #registering-executor }

```java
void registerExecutor(
  String appId,
  String execId,
  ExecutorShuffleInfo executorInfo)
```

`registerExecutor`……FIXME

以下情况会使用 `registerExecutor`：

* 请求 `ExternalBlockHandler` [处理 RegisterExecutor 消息](ExternalBlockHandler.md#RegisterExecutor)以及调用其 [reregisterExecutor](ExternalBlockHandler.md#reregisterExecutor) 时

## <span id="executorRemoved"> 清理已移除 Executor 的本地目录 { #cleaning-up-local-directories-for-removed-executor }

```java
void executorRemoved(
  String executorId,
  String appId)
```

`executorRemoved` 会记录如下 INFO 日志：

```text
Clean up non-shuffle and non-RDD files associated with the finished executor [executorId]
```

`executorRemoved` 在内部注册表 [executors](#executors) 中查找该 executor。

找到时，`executorRemoved` 会记录如下 INFO 日志，并请求[目录清理 Executor](#directoryCleaner)（在单独的线程上）异步[删除](#deleteNonShuffleServiceServedFiles)该 executor 的本地目录。

```text
Cleaning up non-shuffle and non-RDD files in executor [AppExecId]'s [localDirs] local dirs
```

找不到时，`executorRemoved` 会记录如下 INFO 日志：

```text
Executor is not registered (appId=[appId], execId=[executorId])
```

以下情况会使用 `executorRemoved`：

* 调用 `ExternalBlockHandler` 的 [executorRemoved](ExternalBlockHandler.md#executorRemoved) 时

### <span id="deleteNonShuffleServiceServedFiles"> deleteNonShuffleServiceServedFiles { #deletenonshuffleserviceservedfiles }

```java
void deleteNonShuffleServiceServedFiles(
  String[] dirs)
```

`deleteNonShuffleServiceServedFiles` 创建一个 Java [FilenameFilter]({{ java.api }}/java/io/FilenameFilter.html)，筛选出同时满足以下条件的文件：

1. 文件名不以 `.index` 或 `.data` 结尾
1. 启用了 [rddFetchEnabled](#rddFetchEnabled) 时，文件名不以 `rdd_` 开头

`deleteNonShuffleServiceServedFiles` 在输入参数 `dirs` 指定的每个目录中，删除 `FilenameFilter` 筛选出的文件和目录。

`deleteNonShuffleServiceServedFiles` 会记录如下 DEBUG 日志：

```text
Successfully cleaned up files not served by shuffle service in directory: [localDir]
```

如果发生任何异常，`deleteNonShuffleServiceServedFiles` 会记录如下 ERROR 日志：

```text
Failed to delete files not served by shuffle service in directory: [localDir]
```

## <span id="applicationRemoved"> 应用程序移除通知 { #application-removed-notification }

```java
void applicationRemoved(
  String appId,
  boolean cleanupLocalDirs)
```

`applicationRemoved`……FIXME

以下情况会使用 `applicationRemoved`：

* 调用 `ExternalBlockHandler` 的 [applicationRemoved](ExternalBlockHandler.md#applicationRemoved) 时

### <span id="deleteExecutorDirs"> deleteExecutorDirs { #deleteexecutordirs }

```java
void deleteExecutorDirs(
  String[] dirs)
```

`deleteExecutorDirs`……FIXME

## <span id="getBlockData"> 拉取数据块的数据 { #fetching-block-data }

```java
ManagedBuffer getBlockData(
  String appId,
  String execId,
  int shuffleId,
  long mapId,
  int reduceId)
```

`getBlockData`……FIXME

以下情况会使用 `getBlockData`：

* 创建 `ManagedBufferIterator` 时
* 从 `ShuffleManagedBufferIterator` 获取下一个 `ManagedBuffer` 时

## 日志 { #logging }

为 `org.apache.spark.network.shuffle.ExternalShuffleBlockResolver` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.network.shuffle.ExternalShuffleBlockResolver=ALL
```

参见[日志](../spark-logging.md)。

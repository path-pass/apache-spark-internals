# DependencyUtils 工具 { #dependencyutils-utilities }

## <span id="resolveGlobPaths"> resolveGlobPaths { #resolveglobpaths }

```scala
resolveGlobPaths(
  paths: String,
  hadoopConf: Configuration): String
```

`resolveGlobPaths`……FIXME

以下情况会使用 `resolveGlobPaths`：

* 调用 `SparkSubmit` 的 [prepareSubmitEnvironment](spark-submit/SparkSubmit.md#prepareSubmitEnvironment) 时
* 使用 `DependencyUtils` 执行 [resolveAndDownloadJars](#resolveAndDownloadJars) 时

## <span id="downloadFile"> downloadFile { #downloadfile }

```scala
downloadFile(
  path: String,
  targetDir: File,
  sparkConf: SparkConf,
  hadoopConf: Configuration,
  secMgr: SecurityManager): String
```

`downloadFile` 把路径解析为格式正确的 URI，然后根据 scheme 分支处理：

* 对于 scheme `file` 和 `local`，`downloadFile` 返回输入的 `path`
* 对于其他 scheme，`downloadFile`……FIXME

以下情况会使用 `downloadFile`：

* 调用 `SparkSubmit` 的 [prepareSubmitEnvironment](spark-submit/SparkSubmit.md#prepareSubmitEnvironment) 时
* 使用 `DependencyUtils` 执行 [downloadFileList](#downloadFileList) 时

## <span id="downloadFileList"> downloadFileList { #downloadfilelist }

```scala
downloadFileList(
  fileList: String,
  targetDir: File,
  sparkConf: SparkConf,
  hadoopConf: Configuration,
  secMgr: SecurityManager): String
```

`downloadFileList`……FIXME

以下情况会使用 `downloadFileList`：

* 调用 `SparkSubmit` 的 [prepareSubmitEnvironment](spark-submit/SparkSubmit.md#prepareSubmitEnvironment) 时
* 使用 `DependencyUtils` 执行 [resolveAndDownloadJars](#resolveAndDownloadJars) 时

## <span id="resolveMavenDependencies"> resolveMavenDependencies { #resolvemavendependencies }

```scala
resolveMavenDependencies(
  packagesExclusions: String,
  packages: String,
  repositories: String,
  ivyRepoPath: String,
  ivySettingsPath: Option[String]): String
```

`resolveMavenDependencies`……FIXME

以下情况会使用 `resolveMavenDependencies`：

* 调用 `SparkSubmit` 的 [prepareSubmitEnvironment](spark-submit/SparkSubmit.md#prepareSubmitEnvironment) 时（适用于除 Spark Standalone 和 Apache Mesos 之外的所有资源管理器）

## <span id="addJarToClasspath"> 把本地 jar 添加到 ClassLoader { #adding-local-jars-to-classloader }

```scala
addJarToClasspath(
  localJar: String,
  loader: MutableURLClassLoader): Unit
```

`addJarToClasspath` 把 `file` 和 `local` jar（即 `localJar`）添加到类加载器 `loader` 中。

`addJarToClasspath` 解析 `localJar` 的 URI。如果 URI 是 `file` 或 `local`，且 `localJar` 指向的文件存在，就把 `localJar` 添加到 `loader`。否则会记录如下警告日志：

```text
Warning: Local jar /path/to/fake.jar does not exist, skipping.
```

对于其他所有 URI，会记录如下警告日志：

```text
Warning: Skip remote jar hdfs://fake.jar.
```

!!! note
    如果 `localJar` 没有指定 URI（例如 `/path/to/local.jar`），`addJarToClasspath` 默认它是 `file` URI。

## <span id="resolveAndDownloadJars"> resolveAndDownloadJars { #resolveanddownloadjars }

```scala
resolveAndDownloadJars(
  jars: String,
  userJar: String,
  sparkConf: SparkConf,
  hadoopConf: Configuration,
  secMgr: SecurityManager): String
```

`resolveAndDownloadJars`……FIXME

以下情况会使用 `resolveAndDownloadJars`：

* 调用 `DriverWrapper` 的 `setupDependencies` 时（Spark Standalone 集群模式）

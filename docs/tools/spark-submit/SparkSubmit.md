# SparkSubmit { #sparksubmit }

`SparkSubmit` 是 shell 脚本 [spark-submit](index.md) 的[入口点](#main)。

## <span id="shells"><span id="SPARK_SHELL"><span id="SPARKR_SHELL"> 特殊的主资源名称 { #special-primary-resource-names }

`SparkSubmit` 用以下特殊的主资源名称表示 Spark shell，而不是应用程序 jar：

* `spark-shell`
* [pyspark-shell](#PYSPARK_SHELL)
* `sparkr-shell`

### <span id="PYSPARK_SHELL"> pyspark-shell { #pyspark-shell }

以下情况 `SparkSubmit` 会使用 `pyspark-shell`：

* 针对 `.py` 脚本或 `pyspark` 调用 `SparkSubmit` 的 [prepareSubmitEnvironment](#prepareSubmitEnvironment) 时，以及调用它的 [isShell](#isShell) 和 [isPython](#isPython) 时

## <span id="isShell"> isShell { #isshell }

```scala
isShell(
  res: String): Boolean
```

给定的主资源 `res` 表示 [Spark shell](#shells) 时，`isShell` 为 `true`。

以下情况会使用 `isShell`：

* 调用 `SparkSubmit` 的 [prepareSubmitEnvironment](#prepareSubmitEnvironment) 和 [isUserJar](#isUserJar) 时
* 调用 `SparkSubmitArguments` 的 [handleUnknown](SparkSubmitArguments.md#handleUnknown)（并确定应用程序主资源）时

## <span id="actions"> 操作 { #actions }

`SparkSubmit` 根据参数 [action](SparkSubmitArguments.md#action) [执行操作](#doSubmit)。

### <span id="kill"><span id="KILL"> 杀死提交 { #killing-submission }

```scala
kill(
  args: SparkSubmitArguments): Unit
```

`kill`……FIXME

### <span id="printVersion"><span id="PRINT_VERSION"> 显示版本 { #displaying-version }

```scala
printVersion(): Unit
```

`printVersion`……FIXME

### <span id="requestStatus"><span id="REQUEST_STATUS"> 提交状态 { #submission-status }

```scala
requestStatus(
  args: SparkSubmitArguments): Unit
```

`requestStatus`……FIXME

### <span id="SUBMIT"> 提交应用程序 { #submit }

```scala
submit(
  args: SparkSubmitArguments,
  uninitLog: Boolean): Unit
```

除非 [isStandaloneCluster](SparkSubmitArguments.md#isStandaloneCluster) 且 [useRest](SparkSubmitArguments.md#useRest)，否则 `submit` 执行 [doRunMain](#doRunMain)。

当 [isStandaloneCluster](SparkSubmitArguments.md#isStandaloneCluster) 为真且请求使用 REST 提交（[useRest](SparkSubmitArguments.md#useRest)）时，`submit`……FIXME

#### doRunMain { #doRunMain }

```scala
doRunMain(): Unit
```

除非指定了 [proxyUser](SparkSubmitArguments.md#proxyUser)，否则 `doRunMain` 执行 [runMain](#runMain)。

指定了 [proxyUser](SparkSubmitArguments.md#proxyUser) 时，`doRunMain`……FIXME

#### 运行主类 { #runMain }

```scala
runMain(
  args: SparkSubmitArguments,
  uninitLog: Boolean): Unit
```

`runMain` 为给定的 [SparkSubmitArguments](SparkSubmitArguments.md) [准备提交环境](#prepareSubmitEnvironment)（得到 `childArgs`、`childClasspath`、`sparkConf` 和 [childMainClass](#childMainClass)）。

启用 [verbose](SparkSubmitArguments.md#verbose) 时，`runMain` 会记录如下 INFO 日志：

```text
Main class:
[childMainClass]
Arguments:
[childArgs]
Spark config:
[sparkConf_redacted]
Classpath elements:
[childClasspath]
```

<span id="runMain-getSubmitClassLoader">
`runMain` 根据配置属性 `spark.driver.userClassPathFirst` 创建并设置上下文类加载器，并添加（`childClasspath` 中的）jar。

<span id="runMain-mainClass">
`runMain` 加载主类（`childMainClass`）。

如果主类是 [SparkApplication](../SparkApplication.md) 的子类型，`runMain` 就创建一个 `SparkApplication`；否则用该主类创建一个 [JavaMainApplication](../JavaMainApplication.md)。

最后，`runMain` 用 `childArgs` 和 `sparkConf` 调用该 `SparkApplication` 的 [start](../SparkApplication.md#start)。

## <span id="clusterManager"> 集群管理器 { #cluster-managers }

`SparkSubmit` 内置支持一些集群管理器（根据参数 [master](SparkSubmitArguments.md#master) 选择）。

别名 | Master URL
---------|------------
<span id="KUBERNETES"> KUBERNETES | 前缀 `k8s://`
<span id="LOCAL"> LOCAL | 前缀 `local`
<span id="MESOS"> MESOS | 前缀 `mesos`
<span id="STANDALONE"> STANDALONE | 前缀 `spark`
<span id="YARN"> YARN | `yarn`

## 启动独立应用程序 { #main }

```scala
main(
  args: Array[String]): Unit
```

`main` 创建一个 `SparkSubmit`，并用给定的 `args` 调用它的 [doSubmit](#doSubmit)。

## doSubmit { #doSubmit }

```scala
doSubmit(
  args: Array[String]): Unit
```

`doSubmit` 执行 [initializeLogIfNecessary](#initializeLogIfNecessary)。

`doSubmit` [解析](#parseArguments)给定的 `args` 中的参数（得到一个 [SparkSubmitArguments](SparkSubmitArguments.md)）。

打开选项 [verbose](SparkSubmitArguments.md#verbose) 时，`doSubmit` 会把 `appArgs` 打印到标准输出。

`doSubmit` 根据 [action](SparkSubmitArguments.md#action) 分支处理。

操作 | 处理方法
-------|--------
 `SUBMIT` | [submit](#submit)
 `KILL` | [kill](#kill)
 `REQUEST_STATUS` | [requestStatus](#requestStatus)
 `PRINT_VERSION` | [printVersion](#printVersion)

---

以下情况会使用 `doSubmit`：

* 启动独立应用程序 `InProcessSparkSubmit` 时
* [启动](#main)独立应用程序 `SparkSubmit` 时

### 解析参数 { #parseArguments }

```scala
parseArguments(
  args: Array[String]): SparkSubmitArguments
```

`parseArguments` 用给定的 `args` 创建一个 [SparkSubmitArguments](SparkSubmitArguments.md)。

### prepareSubmitEnvironment { #prepareSubmitEnvironment }

```scala
prepareSubmitEnvironment(
  args: SparkSubmitArguments,
  conf: Option[HadoopConfiguration] = None): (Seq[String], Seq[String], SparkConf, String)
```

`prepareSubmitEnvironment` 创建一个由以下内容组成的四元组：

1. `childArgs`：参数
1. `childClasspath`：类路径元素
1. `sysProps`：[Spark 属性](../../spark-properties.md)
1. [childMainClass](#childMainClass)

!!! tip
    使用命令行选项 `--verbose`，可以把元组的元素打印到标准输出。

`prepareSubmitEnvironment`……FIXME

在 `CLIENT` 部署模式下，如果 [isPython](SparkSubmitArguments.md#isPython) 为真，`prepareSubmitEnvironment` 会根据 [primaryResource](SparkSubmitArguments.md#primaryResource) 设置以下内容：

* 对于 [pyspark-shell](#PYSPARK_SHELL)，[mainClass](SparkSubmitArguments.md#mainClass) 为 `org.apache.spark.api.python.PythonGatewayServer`

* 否则，[mainClass](SparkSubmitArguments.md#mainClass) 为 `org.apache.spark.deploy.PythonRunner`，并设置 Python 主文件、额外的 Python 文件和 [childArgs](SparkSubmitArguments.md#childArgs)

`prepareSubmitEnvironment`……FIXME

`prepareSubmitEnvironment` 根据参数 [master](#clusterManager) 确定集群管理器。

对于 [KUBERNETES](#KUBERNETES)，`prepareSubmitEnvironment` 执行 [checkAndGetK8sMasterUrl](../../Utils.md#checkAndGetK8sMasterUrl)。

`prepareSubmitEnvironment`……FIXME

以下情况会使用 `prepareSubmitEnvironment`：……FIXME

### childMainClass { #childMainClass }

`childMainClass` 是 [prepareSubmitEnvironment](#prepareSubmitEnvironment) 结果元组中的第 4 个（也是最后一个）元素。

```scala
// (childArgs, childClasspath, sparkConf, childMainClass)
(Seq[String], Seq[String], SparkConf, String)
```

根据 [deployMode](SparkSubmitArguments.md#deployMode)，`childMainClass` 可以是：

部署模式 | Master URL | childMainClass
---------|----------|---------
 `client` | 任意 | [mainClass](SparkSubmitArguments.md#mainClass)
 `cluster` | [KUBERNETES](#KUBERNETES) | <span id="KUBERNETES_CLUSTER_SUBMIT_CLASS"><span id="KubernetesClientApplication"> `KubernetesClientApplication`
 `cluster` | [MESOS](#MESOS) | [RestSubmissionClientApp](#REST_CLUSTER_SUBMIT_CLASS)（用于 [REST 提交 API](SparkSubmitArguments.md#useRest)）
 `cluster` | [STANDALONE](#STANDALONE) | <span id="REST_CLUSTER_SUBMIT_CLASS"> `RestSubmissionClientApp`（用于 [REST 提交 API](SparkSubmitArguments.md#useRest)）
 `cluster` | [STANDALONE](#STANDALONE) | <span id="STANDALONE_CLUSTER_SUBMIT_CLASS"> `ClientApp`
 `cluster` | [YARN](#YARN) | <span id="YARN_CLUSTER_SUBMIT_CLASS"> `YarnClusterApplication`

### <span id="isKubernetesClient"> isKubernetesClient { #iskubernetesclient }

`prepareSubmitEnvironment` 用标志 `isKubernetesClient` 表示：

* [集群管理器](#clusterManager)是 [Kubernetes](#KUBERNETES)
* [部署模式](#deployMode)是 [client](#CLIENT)

### <span id="isKubernetesClusterModeDriver"> isKubernetesClusterModeDriver { #iskubernetesclustermodedriver }

`prepareSubmitEnvironment` 用标志 `isKubernetesClusterModeDriver` 表示：

* [isKubernetesClient](#isKubernetesClient)
* 启用了配置属性 `spark.kubernetes.submitInDriver`（[Spark on Kubernetes]({{ book.spark_k8s }}/configuration-properties/#spark.kubernetes.submitInDriver)）

### <span id="renameResourcesToLocalFS"> renameResourcesToLocalFS { #renameresourcestolocalfs }

```scala
renameResourcesToLocalFS(
  resources: String,
  localResources: String): String
```

`renameResourcesToLocalFS`……FIXME

`renameResourcesToLocalFS` 用于 [isKubernetesClusterModeDriver](#isKubernetesClusterModeDriver) 模式。

### <span id="downloadResource"> downloadResource { #downloadresource }

```scala
downloadResource(
  resource: String): String
```

`downloadResource`……FIXME

## <span id="isInternal"> 检查资源是否为内部资源 { #checking-whether-resource-is-internal }

```scala
isInternal(
  res: String): Boolean
```

给定的 `res` 为 [spark-internal](../SparkLauncher.md#NO_RESOURCE) 时，`isInternal` 为 `true`。

以下情况会使用 `isInternal`：

* 调用 `SparkSubmit` 的 [isUserJar](#isUserJar) 时
* 调用 `SparkSubmitArguments` 的 [handleUnknown](SparkSubmitArguments.md#handleUnknown) 时

## <span id="isUserJar"> isUserJar { #isuserjar }

```scala
isUserJar(
  res: String): Boolean
```

给定的 `res` 不属于以下任何一种时，`isUserJar` 为 `true`：

* `isShell`
* [isPython](#isPython)
* [isInternal](#isInternal)
* `isR`

以下情况会使用 `isUserJar`：

* FIXME

## isPython { #isPython }

```scala
isPython(
  res: String): Boolean
```

给定的主资源 `res` 表示 PySpark 应用程序时，`isPython` 为真（`true`）：

* `.py` 脚本
* [pyspark-shell](#PYSPARK_SHELL)

---

以下情况会使用 `isPython`：

* 调用 `SparkSubmit` 的 [isUserJar](#isUserJar) 时
* 请求 `SparkSubmitArguments` [处理未知选项](SparkSubmitArguments.md#handleUnknown)时

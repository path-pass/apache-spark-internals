# SparkSubmitArguments { #sparksubmitarguments }

调用 `SparkSubmit` 的 [parseArguments](SparkSubmit.md#parseArguments) 时，会创建 `SparkSubmitArguments`。

`SparkSubmitArguments` 是一种自定义的 `SparkSubmitArgumentsParser`，通过 [handle](#handle) 处理脚本 [spark-submit](index.md) 的命令行参数，[各操作](index.md#actions)执行时会用到这些参数（可能还会显式传入环境 `env`）。

[启动脚本 spark-submit](#main) 时，会只传入 `args` 创建 `SparkSubmitArguments`，之后在 [verbose 模式](#verbose-mode)下用它打印参数。

## 创建实例 { #creating-instance }

创建 `SparkSubmitArguments` 需要以下参数：

* <span id="args"> 参数（`Seq[String]`）
* <span id="env"> 环境变量（默认值：`sys.env`）

以下情况会创建 `SparkSubmitArguments`：

* 调用 `SparkSubmit` 的 [parseArguments](SparkSubmit.md#parseArguments) 时

## 操作 { #action }

```scala
action: SparkSubmitAction
```

[SparkSubmit](SparkSubmit.md) 用 `action` 决定[执行](SparkSubmit.md#doSubmit)时要做什么。

`action` 可以是以下 `SparkSubmitAction` 之一：

操作 | 说明
-------|------------
 `SUBMIT` | 未指定时的默认操作
 `KILL` | 对应开关 [--kill](SparkSubmitOptionParser.md#KILL_SUBMISSION)
 `REQUEST_STATUS` | 对应开关 [--status](SparkSubmitOptionParser.md#STATUS)
 `PRINT_VERSION` | 对应开关 [--version](SparkSubmitOptionParser.md#VERSION)

默认情况下（[创建](#creating-instance) `SparkSubmitAction` 时），`action` 未定义（`null`）。

执行 [validateArguments](#validateArguments) 时会校验 `action`。

## 命令行选项 { #command-line-options }

### <span id="files"> --files { #-files }

* 配置属性：[spark.files](../../configuration-properties.md#spark.files)
* 配置属性（Spark on YARN）：`spark.yarn.dist.files`

使用选项 `--verbose` 时会打印到标准输出

调用 `SparkSubmit` 的 [prepareSubmitEnvironment](SparkSubmit.md#prepareSubmitEnvironment) 时，这些文件会经过：

* [resolveGlobPaths](../DependencyUtils.md#resolveGlobPaths)
* [downloadFileList](../DependencyUtils.md#downloadFileList)
* [renameResourcesToLocalFS](SparkSubmit.md#renameResourcesToLocalFS)
* [downloadResource](SparkSubmit.md#downloadResource)

## <span id="loadEnvironmentArguments"> 加载 Spark 属性 { #loading-spark-properties }

```scala
loadEnvironmentArguments(): Unit
```

`loadEnvironmentArguments` 为 [spark-submit](index.md) 的本次执行加载 Spark 属性。

`loadEnvironmentArguments` 先读取命令行选项，然后读取 Spark 属性和系统环境变量。

!!! note
    Spark 配置属性以 `spark.` 为前缀，可以用命令行选项 `--conf [key=value]` 设置。

## 处理选项 { #handle }

??? note "SparkSubmitOptionParser"

    ```scala
    handle(
      opt: String,
      value: String): Boolean
    ```

    `handle` 是 [SparkSubmitOptionParser](SparkSubmitOptionParser.md#handle) 抽象的一部分。

`handle` 解析输入参数 `opt`，并把给定的 `value` 赋给相应的属性。

最后，如果本次处理的[操作](#action)不是 [PRINT_VERSION](#action)，`handle` 就返回 `true`，否则返回 `false`。

 用户选项（`opt`）| 属性
----|---------
 `--kill` | [action](#action)
 `--name` | [name](#name)
 [--remote](SparkSubmitOptionParser.md#REMOTE) | [maybeRemote](#maybeRemote)
 `--status` | [action](#action)
 `--version` | [action](#action)
 ... | ...

## maybeRemote { #maybeRemote }

```scala
maybeRemote: Option[String]
```

`maybeRemote` 按以下优先级顺序取值：

1. 命令行选项 [--remote](SparkSubmitOptionParser.md#REMOTE)
1. 配置属性 `spark.remote`
1. 环境变量 `SPARK_REMOTE`

`maybeRemote` 不能与 [master](#maybeMaster) 或[部署模式](#deployMode)同时使用。
它们是互斥的。

如果没有指定 `maybeRemote`，就使用 [maybeMaster](#maybeMaster)。

调用 `SparkSubmitArguments` 的 [toString](#toString) 时，可能会显示 `maybeRemote`。

## <span id="mergeDefaultSparkProperties"> mergeDefaultSparkProperties { #mergedefaultsparkproperties }

```scala
mergeDefaultSparkProperties(): Unit
```

`mergeDefaultSparkProperties` 把[默认 Spark 属性文件（即 `spark-defaults.conf`）](../../spark-properties.md#spark-defaults-conf)中的 Spark 属性与通过命令行选项 `--conf` 指定的属性合并。

## isPython { #isPython }

```scala
isPython: Boolean = false
```

`isPython` 表示应用程序资源是否为 [PySpark 应用程序](SparkSubmit.md#isPython)（Python 脚本或 [pyspark](../pyspark.md) shell）。

请求 `SparkSubmitArguments` [处理未知选项](#handleUnknown)时，`isPython` 取 [isPython](SparkSubmit.md#isPython) 的结果。

### Client 部署模式 { #client-deploy-mode }

启用标志 [isPython](#isPython) 时，[SparkSubmit](SparkSubmit.md#prepareSubmitEnvironment) 根据 [primaryResource](#primaryResource) 确定 [mainClass](#mainClass)（以及 [childArgs](#childArgs)）。

primaryResource | mainClass
----------------|----------
 `pyspark-shell` | `org.apache.spark.api.python.PythonGatewayServer` ([PySpark]({{ book.pyspark }}/PythonGatewayServer/))
 *其他任何值* | `org.apache.spark.deploy.PythonRunner`（[PySpark]({{ book.pyspark }}/PythonRunner/)）

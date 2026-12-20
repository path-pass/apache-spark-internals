# SparkSubmitCommandBuilder { #sparksubmitcommandbuilder }

`SparkSubmitCommandBuilder` 是一种 [AbstractCommandBuilder](../AbstractCommandBuilder.md)。

`SparkSubmitCommandBuilder` 用于构建命令，[spark-submit](index.md#main) 和 [SparkLauncher](../SparkLauncher.md) 用这个命令启动 Spark 应用程序。

`SparkSubmitCommandBuilder` 根据第一个参数区分各种 shell：

1. `pyspark-shell-main`
2. `sparkr-shell-main`
3. `run-example`

`SparkSubmitCommandBuilder` 用 `OptionParser`（一种 [SparkSubmitOptionParser](SparkSubmitOptionParser.md)）解析命令行参数。`OptionParser` 提供以下方法：

1. `handle`：处理已知选项（见下表），设置内部属性 `master`、`deployMode`、`propertiesFile`、`conf`、`mainClass`、`sparkArgs`。

2. `handleUnknown`：处理无法识别的选项，这类选项 *通常* 会导致错误消息 `Unrecognized option`。

3. `handleExtraArgs`：处理额外参数，这些参数被视为 Spark 应用程序的参数。

!!! NOTE
    对于 `spark-shell`，它假定应用程序参数位于 ``spark-submit`` 的参数之后。

## <span id="PYSPARK_SHELL"> 应用程序资源 pyspark-shell-main { #pyspark-shell-main }

启动 shell 脚本 `bin/pyspark`（以及 `bin\pyspark2.cmd`）时，它们会调用 [bin/spark-submit](index.md)，以应用程序资源 `pyspark-shell-main` 作为第一个参数（后面跟着选项 `--name "PySparkShell"` 等）。

以下情况会使用 `pyspark-shell-main`：

* [创建](#creating-instance) `SparkSubmitCommandBuilder`，然后请求它[构建命令](#buildCommand)（实际上是 [buildPySparkShellCommand](#buildPySparkShellCommand)）时

## 构建命令 { #buildCommand }

??? note "AbstractCommandBuilder"

    ```java
    List<String> buildCommand(
      Map<String, String> env)
    ```

    `buildCommand` 是 [AbstractCommandBuilder](../AbstractCommandBuilder.md#buildCommand) 抽象的一部分。

`buildCommand` 根据[应用程序资源](../AbstractCommandBuilder.md#appResource)分支处理。

应用程序资源 | 命令构建方法
---------------------|----------------
 [pyspark-shell-main](#pyspark-shell-main)（且 [isSpecialCommand](#isSpecialCommand) 为假）| [buildPySparkShellCommand](#buildPySparkShellCommand)
 `sparkr-shell-main`（且 [isSpecialCommand](#isSpecialCommand) 为假）| [buildSparkRCommand](#buildSparkRCommand)
 *其他任何值* | [buildSparkSubmitCommand](#buildSparkSubmitCommand)

### buildPySparkShellCommand { #buildPySparkShellCommand }

```java
List<String> buildPySparkShellCommand(
  Map<String, String> env)
```

??? note "appArgs 应为空"
    `buildPySparkShellCommand` 会确保：

    * 没有 [appArgs](#appArgs)
    * 如果有 [appArgs](#appArgs)，第一个参数不是 Python 脚本（扩展名为 `.py` 的文件）

`buildPySparkShellCommand` 把[应用程序资源](../AbstractCommandBuilder.md#appResource)设为 `pyspark-shell`。

??? note "pyspark-shell-main 被重新定义为 pyspark-shell"
    针对应用程序资源 `pyspark-shell-main` 请求[命令](#buildCommand)时，会执行 `buildPySparkShellCommand`，此时该应用程序资源被重新定义（*重置*）为 `pyspark-shell`。

`buildPySparkShellCommand` 用给定的 `env` 和 `PYSPARK_SUBMIT_ARGS` 执行 [constructEnvVarArgs](#constructEnvVarArgs)。

`buildPySparkShellCommand` 定义一个内部集合 `pyargs`，存放要执行的 shell 命令的各个部分。

`buildPySparkShellCommand` 按以下顺序选取第一个已指定的值，将其作为 Python 可执行文件存入 `pyargs`：

* 配置属性 `spark.pyspark.driver.python`
* 配置属性 `spark.pyspark.python`
* 环境变量 `PYSPARK_DRIVER_PYTHON`
* 环境变量 `PYSPARK_PYTHON`
* `python3`

如果指定了以下配置，`buildPySparkShellCommand` 会设置相应的环境变量（供 Python 可执行文件使用）。

环境变量 | 配置属性
---------------------|-----------------------
 `PYSPARK_PYTHON` | `spark.pyspark.python`
 `SPARK_REMOTE` | 选项 [remote](../AbstractCommandBuilder.md#remote) 或 `spark.remote`

最后，如果指定了 `PYSPARK_DRIVER_PYTHON_OPTS`，`buildPySparkShellCommand` 会复制其中的所有选项。

### buildSparkSubmitCommand { #buildSparkSubmitCommand }

```java
List<String> buildSparkSubmitCommand(
  Map<String, String> env)
```

`buildSparkSubmitCommand` 首先[构建所谓的有效配置](#getEffectiveConfig)。处于 [client 模式](#isClientMode)时，`buildSparkSubmitCommand` 会把 [spark.driver.extraClassPath](../../driver.md#spark_driver_extraClassPath) 添加到生成的 Spark 命令中。

`buildSparkSubmitCommand` 传入额外的类路径（仅限 `client` 部署模式），[构建 Java 命令的第一部分](../AbstractCommandBuilder.md#buildJavaCommand)。

??? FIXME "补充 `isThriftServer` 的情况"

`buildSparkSubmitCommand` 追加环境变量 `SPARK_SUBMIT_OPTS` 和 `SPARK_JAVA_OPTS`。

（仅限 `client` 部署模式）……

??? FIXME "详述 client 部署模式的情况"

`addPermGenSizeOpt` 的情况……待详述

??? FIXME "详述 `addPermGenSizeOpt`"

`buildSparkSubmitCommand` 追加 `org.apache.spark.deploy.SparkSubmit` 以及（用 [buildSparkSubmitArgs](#buildSparkSubmitArgs) 生成的）命令行参数。

## <span id="buildSparkSubmitArgs"> buildSparkSubmitArgs { #buildsparksubmitargs }

```java
List<String> buildSparkSubmitArgs()
```

`buildSparkSubmitArgs` 为 [spark-submit](index.md) 构建命令行参数列表。

`buildSparkSubmitArgs` 用 [SparkSubmitOptionParser](SparkSubmitOptionParser.md) 添加 `spark-submit` 能识别的命令行参数（`spark-submit` 稍后执行时，会用同一个 `SparkSubmitOptionParser` 解析器解析命令行参数）。

以下情况会使用 `buildSparkSubmitArgs`：

* 调用 `InProcessLauncher` 的 `startApplication` 时
* 调用 `SparkLauncher` 的 [createBuilder](../SparkLauncher.md#createBuilder) 时
* 调用 `SparkSubmitCommandBuilder` 的 [buildSparkSubmitCommand](#buildSparkSubmitCommand) 和 [constructEnvVarArgs](#constructEnvVarArgs) 时

## SparkSubmitCommandBuilder 属性与 SparkSubmitOptionParser 属性的对应关系 { #sparksubmitcommandbuilder-properties-and-sparksubmitoptionparser-attributes }

SparkSubmitCommandBuilder 属性 | SparkSubmitOptionParser 属性
---------|---------
 `verbose` | `VERBOSE`
 `master` | `MASTER [master]`
 `deployMode` | `DEPLOY_MODE [deployMode]`
 `appName` | `NAME [appName]`
 `conf` | `CONF [key=value]*`
 `propertiesFile` | `PROPERTIES_FILE [propertiesFile]`
 `jars` | `JARS [comma-separated jars]`
 `files` | `FILES [comma-separated files]`
 `pyFiles` | `PY_FILES [comma-separated pyFiles]`
 `mainClass` | `CLASS [mainClass]`
 `sparkArgs` | `sparkArgs`（直接传递）
 `appResource` | `appResource`（直接传递）
 `appArgs` | `appArgs`（直接传递）

<!---
## Review Me

### `getEffectiveConfig` Internal Method { #getEffectiveConfig }

```java
Map<String, String> getEffectiveConfig()
```

`getEffectiveConfig` internal method builds `effectiveConfig` that is `conf` with the Spark properties file loaded (using [loadPropertiesFile](../AbstractCommandBuilder.md#loadPropertiesFile) internal method) skipping keys that have already been loaded (it happened when the command-line options were parsed in handle method).

!!! note

    Command-line options (e.g. `--driver-class-path`) have higher precedence than their corresponding Spark settings in a Spark properties file (e.g. `spark.driver.extraClassPath`). You can therefore control the final settings by overriding Spark settings on command line using the command-line options.
    charset and trims white spaces around values.

### `isClientMode` Internal Method { #isClientMode }

```java
private boolean isClientMode(Map<String, String> userProps)
```

`isClientMode` checks `master` first (from the command-line options) and then `spark.master` Spark property. Same with `deployMode` and `spark.submit.deployMode`.

!!! caution

    FIXME Review `master` and `deployMode`. How are they set?

`isClientMode` responds positive when no explicit master and `client` deploy mode set explicitly.

## OptionParser { #OptionParser }

`OptionParser` is a custom [SparkSubmitOptionParser](SparkSubmitOptionParser.md) that `SparkSubmitCommandBuilder` uses to parse command-line arguments. It defines all the [SparkSubmitOptionParser callbacks](SparkSubmitOptionParser.md), i.e. handle, handleUnknown, and handleExtraArgs, for command-line argument handling.

### OptionParser's `handle` Callback { #OptionParser-handle }

```scala
boolean handle(String opt, String value)
```

`OptionParser` comes with a custom `handle` callback (from the [SparkSubmitOptionParser callbacks](SparkSubmitOptionParser.md)).

**`handle` Method**

<table markdown="1">
<tr markdown="1">
<th markdown="span">Command-Line Option</th>
<th markdown="span">Property / Behaviour</th>
</tr>
<tr markdown="1">
<td markdown="block">

`--master`

</td>
<td markdown="block">

`master`

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--deploy-mode`

</td>
<td markdown="block">

`deployMode`

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--properties-file`

</td>
<td markdown="block">

`propertiesFile`

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--driver-memory`

</td>
<td markdown="block">

Sets `spark.driver.memory` (in `conf`)

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--driver-java-options`

</td>
<td markdown="block">

Sets `spark.driver.extraJavaOptions` (in `conf`)

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--driver-library-path`

</td>
<td markdown="block">

Sets `spark.driver.extraLibraryPath` (in `conf`)

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--driver-class-path`

</td>
<td markdown="block">

Sets `spark.driver.extraClassPath` (in `conf`)

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--conf`

</td>
<td markdown="block">

Expects a `key=value` pair that it puts in `conf`

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--class`

</td>
<td markdown="block">

Sets `mainClass` (in `conf`).

It may also set `allowsMixedArguments` and `appResource` if the execution is for one of the special classes, i.e. [spark-shell](../spark-shell.md), `SparkSQLCLIDriver`, or HiveThriftServer2.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--kill` | `--status`

</td>
<td markdown="block">

Disables `isAppResourceReq` and adds itself with the value to `sparkArgs`.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--help` | `--usage-error`

</td>
<td markdown="block">

Disables `isAppResourceReq` and adds itself to `sparkArgs`.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`--version`

</td>
<td markdown="block">

Disables `isAppResourceReq` and adds itself to `sparkArgs`.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

_anything else_

</td>
<td markdown="block">

Adds an element to `sparkArgs`

</td>
</tr>
</table>

### OptionParser's `handleUnknown` Method { #OptionParser-handleUnknown }

```scala
boolean handleUnknown(String opt)
```

If `allowsMixedArguments` is enabled, `handleUnknown` simply adds the input `opt` to `appArgs` and allows for further [parsing of the argument list](SparkSubmitOptionParser.md#parse).

!!! caution

    FIXME Where's `allowsMixedArguments` enabled?

If `isExample` is enabled, `handleUnknown` sets `mainClass` to be `org.apache.spark.examples.[opt]` (unless the input `opt` has already the package prefix) and stops further [parsing of the argument list](SparkSubmitOptionParser.md#parse).

!!! caution

    FIXME Where's `isExample` enabled?

Otherwise, `handleUnknown` sets `appResource` and stops further [parsing of the argument list](SparkSubmitOptionParser.md#parse).

### OptionParser's `handleExtraArgs` Method { #OptionParser-handleExtraArgs }

```scala
void handleExtraArgs(List<String> extra)
```

`handleExtraArgs` adds all the `extra` arguments to `appArgs`.
-->

# SparkLauncher { #sparklauncher }

`SparkLauncher` 是以编程方式启动 Spark 应用程序的接口，即从代码中启动（而不是直接用 [spark-submit](spark-submit/index.md)）。它用构建器模式配置 Spark 应用程序，并用 [spark-submit](spark-submit/index.md) 把应用程序作为子进程启动。

`SparkLauncher` 用 [SparkSubmitCommandBuilder](spark-submit/SparkSubmitCommandBuilder.md) 构建启动 Spark 应用程序的 Spark 命令。

## <span id="NO_RESOURCE"> spark-internal { #spark-internal }

`SparkLauncher` 把 `spark-internal`（`NO_RESOURCE`）定义为一个特殊值，告诉 Spark 不要把应用程序资源（*主资源*）当作普通文件处理，而是当作一个虚拟资源，由集群管理器（例如 Spark on YARN 或 [Spark on Kubernetes]({{ book.spark_k8s }})）负责查找并提交执行。

以下情况会使用特殊值 `spark-internal`：

* 调用 `SparkSubmit` 的 [prepareSubmitEnvironment](spark-submit/SparkSubmit.md#prepareSubmitEnvironment)，检查是否要把 [primaryResource](spark-submit/SparkSubmitArguments.md#primaryResource) 加入以下参数时：
  * `--jar`（用于 `cluster` 部署模式下的 Spark on YARN）
  * `--primary-*` 参数，并定义参数 `--main-class`（用于 `cluster` 部署模式下、主类为 `KubernetesClientApplication` 的 [Spark on Kubernetes]({{ book.spark_k8s }})）
* 请求 `SparkSubmit` [检查资源是否为内部资源](spark-submit/SparkSubmit.md#isInternal)时

## 其他 { #other }

**``SparkLauncher`` 用于配置 Spark 应用程序启动方式的构建器方法**

<table markdown="1">
<tr markdown="1">
<th markdown="span">设置方法</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

`addAppArgs(String... args)`

</td>
<td markdown="block">

为 Spark 应用程序添加命令行参数。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`addFile(String file)`

</td>
<td markdown="block">

添加一个随 Spark 应用程序一起提交的文件。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`addJar(String jar)`

</td>
<td markdown="block">

添加一个随应用程序一起提交的 jar 文件。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`addPyFile(String file)`

</td>
<td markdown="block">

添加一个随 Spark 应用程序一起提交的 Python 文件 / zip / egg。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`addSparkArg(String arg)`

</td>
<td markdown="block">

为 Spark 调用添加一个不带值的参数。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`addSparkArg(String name, String value)`

</td>
<td markdown="block">

为 Spark 调用添加一个带值的参数。它能识别已知的命令行参数，即 `--master`、`--properties-file`、`--conf`、`--class`、`--jars`、`--files` 和 `--py-files`。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`directory(File dir)`

</td>
<td markdown="block">

设置 spark-submit 的工作目录。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`redirectError()`

</td>
<td markdown="block">

把 stderr 重定向到 stdout。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`redirectError(File errFile)`

</td>
<td markdown="block">

把错误输出重定向到指定的文件 `errFile`。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`redirectError(ProcessBuilder.Redirect to)`

</td>
<td markdown="block">

把错误输出重定向到指定的 Redirect `to`。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`redirectOutput(File outFile)`

</td>
<td markdown="block">

把输出重定向到指定的文件 `outFile`。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`redirectOutput(ProcessBuilder.Redirect to)`

</td>
<td markdown="block">

把标准输出重定向到指定的 Redirect `to`。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`redirectToLog(String loggerName)`

</td>
<td markdown="block">

把所有输出记录到日志，并重定向到指定名称的 logger。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`setAppName(String appName)`

</td>
<td markdown="block">

设置 Spark 应用程序的名称

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`setAppResource(String resource)`

</td>
<td markdown="block">

设置应用程序主资源，即 Scala/Java 应用程序 jar 文件的位置。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`setConf(String key, String value)`

</td>
<td markdown="block">

设置一个 Spark 属性。要求 `key` 以 `spark.` 为前缀。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`setDeployMode(String mode)`

</td>
<td markdown="block">

设置部署模式。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`setJavaHome(String javaHome)`

</td>
<td markdown="block">

设置自定义的 `JAVA_HOME`。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`setMainClass(String mainClass)`

</td>
<td markdown="block">

设置主类。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`setMaster(String master)`

</td>
<td markdown="block">

设置 master URL。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`setPropertiesFile(String path)`

</td>
<td markdown="block">

设置内部属性 `propertiesFile`。

参见[内部方法 `loadPropertiesFile`](AbstractCommandBuilder.md#loadPropertiesFile)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`setSparkHome(String sparkHome)`

</td>
<td markdown="block">

设置自定义的 `SPARK_HOME`。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

`setVerbose(boolean verbose)`

</td>
<td markdown="block">

为 SparkSubmit 启用详细报告。

</td>
</tr>
</table>

配置好 Spark 应用程序的启动方式后，用方法 `launch()` 启动一个子进程，由它启动配置好的 Spark 应用程序。不过，推荐改用方法 `startApplication`。

```scala
import org.apache.spark.launcher.SparkLauncher

val command = new SparkLauncher()
  .setAppResource("SparkPi")
  .setVerbose(true)

val appHandle = command.startApplication()
```

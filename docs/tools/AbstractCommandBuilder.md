# AbstractCommandBuilder { #abstractcommandbuilder }

`AbstractCommandBuilder` 是[启动命令构建器](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### 构建命令 { #buildCommand }

```java
List<String> buildCommand(
  Map<String, String> env)
```

构建在命令行上启动脚本的命令

参见：

* [SparkClassCommandBuilder](SparkClassCommandBuilder.md#buildCommand)
* [SparkSubmitCommandBuilder](spark-submit/SparkSubmitCommandBuilder.md#buildCommand)

以下情况会使用：

* 请求 `Main` [构建命令](Main.md#buildCommand)时

## 实现 { #implementations }

* [SparkClassCommandBuilder](SparkClassCommandBuilder.md)
* [SparkSubmitCommandBuilder](spark-submit/SparkSubmitCommandBuilder.md)
* WorkerCommandBuilder

## <span id="buildJavaCommand"> buildJavaCommand { #buildjavacommand }

```java
List<String> buildJavaCommand(
  String extraClassPath)
```

`buildJavaCommand` 为 Spark 应用程序构建 Java 命令（由以下元素组成：可执行文件 `java` 的路径、文件 `java-opts` 中的 JVM 选项，以及类路径）。

如果设置了 `javaHome`，`buildJavaCommand` 把 `[javaHome]/bin/java` 添加到生成的 Java 命令中。否则使用 `JAVA_HOME`；如果前面的检查都不成功，最后退回到 Java 系统属性 `java.home`。

!!! caution

    FIXME 内部属性 `javaHome` 由谁、在何时设置？

如果[配置目录](#configuration-directory)中存在文件 `java-opts`，`buildJavaCommand` 会从中加载额外的 Java 选项，并添加到生成的 Java 命令中。

最后，`buildJavaCommand` [构建类路径](#buildClassPath)（额外类路径非空时一并加入），并将类路径作为 `-cp` 选项的参数添加到生成的 Java 命令中。

## <span id="buildClassPath"> buildClassPath { #buildclasspath }

```java
List<String> buildClassPath(
  String appClassPath)
```

`buildClassPath` 为 Spark 应用程序构建类路径。

!!! NOTE
    目录路径的末尾总是带有操作系统特定的文件分隔符。

`buildClassPath` 按以下顺序添加：

1. 环境变量 `SPARK_CLASSPATH`
2. 输入的 `appClassPath`
3. [配置目录](#getConfDir)
4. （仅当设置了 `SPARK_PREPEND_CLASSES` 或 `SPARK_TESTING` 为 `1` 时）`classes`、`test-classes` 中本地编译的 Spark 类，以及 Core 的 jar。

    !!! caution

        FIXME 详述“本地编译的 Spark 类”。

5. （仅当 `SPARK_SQL_TESTING` 为 `1` 时）……

    !!! caution

        FIXME 详述 SQL 测试的情况

6. 环境变量 `HADOOP_CONF_DIR`

7. 环境变量 `YARN_CONF_DIR`

8. 环境变量 `SPARK_DIST_CLASSPATH`

!!! note

    先查询 `childEnv`，再查询系统属性。对 `AbstractCommandBuilder`（以及 `SparkSubmitCommandBuilder`）来说，它总是为空。

## <span id="loadPropertiesFile"> 加载属性文件 { #loading-properties-file }

```java
Properties loadPropertiesFile()
```

`loadPropertiesFile` 从（命令行上指定的）属性文件或[配置目录](#configuration-directory)中的 [spark-defaults.conf](../spark-properties.md#spark-defaults-conf) 加载 Spark 设置。

`loadPropertiesFile` 从以下文件加载设置，从第一个开始依次检查每个位置，直到找到第一个属性文件为止：

1. `propertiesFile`（如果用命令行选项 `--properties-file` 指定，或由 `AbstractCommandBuilder.setPropertiesFile` 设置）。
2. `[SPARK_CONF_DIR]/spark-defaults.conf`
3. `[SPARK_HOME]/conf/spark-defaults.conf`

## <span id="getConfDir"><span id="configuration-directory"> Spark 的配置目录 { #sparks-configuration-directory }

`AbstractCommandBuilder` 用 `getConfDir` 确定 Spark 应用程序当前的配置目录。

它使用 `SPARK_CONF_DIR`（来自总是为空的 `childEnv`，或来自环境变量），否则退回到 `[SPARK_HOME]/conf`（`SPARK_HOME` 来自 [getSparkHome](#getSparkHome)）。

## <span id="getSparkHome"><span id="home-directory"> Spark 的主目录 { #sparks-home-directory }

`AbstractCommandBuilder` 用 `getSparkHome` 确定 Spark 应用程序的 Spark 主目录。

它使用 `SPARK_HOME`（来自总是为空的 `childEnv`，或来自环境变量）。

如果没有设置 `SPARK_HOME`，Spark 抛出 `IllegalStateException`：

```text
Spark home not found; set it explicitly or use the SPARK_HOME environment variable.
```

## 应用程序资源 { #appResource }

```java
String appResource
```

`AbstractCommandBuilder` 用变量 `appResource` 保存应用程序资源的名称。

`appResource` 可以是以下应用程序资源名称之一：

标识符 | appResource
-----------|------------
 `pyspark-shell-main` | `pyspark-shell-main`
 `sparkr-shell-main` | `sparkr-shell-main`
 `run-example` | [findExamplesAppJar](spark-submit/SparkSubmitCommandBuilder.md#findExamplesAppJar)
 `pyspark-shell` | [buildPySparkShellCommand](spark-submit/SparkSubmitCommandBuilder.md#buildPySparkShellCommand)
 `sparkr-shell` | [buildSparkRCommand](spark-submit/SparkSubmitCommandBuilder.md#buildSparkRCommand)

以下情况可以指定 `appResource`：

* 调用 `AbstractLauncher` 的 [setAppResource](AbstractLauncher.md#setAppResource) 时
* [创建](spark-submit/SparkSubmitCommandBuilder.md#creating-instance) `SparkSubmitCommandBuilder` 时
* 请求 `SparkSubmitCommandBuilder.OptionParser` 处理[已知](spark-submit/SparkSubmitCommandBuilder.OptionParser.md#handle)或[未知](spark-submit/SparkSubmitCommandBuilder.OptionParser.md#handleUnknown)选项时

以下情况会使用 `appResource`：

* 调用 `SparkLauncher` 的 [startApplication](SparkLauncher.md#startApplication) 时
* 请求 `SparkSubmitCommandBuilder` [构建命令](spark-submit/SparkSubmitCommandBuilder.md#buildCommand)以及调用它的 [buildSparkSubmitArgs](spark-submit/SparkSubmitCommandBuilder.md#buildSparkSubmitArgs) 时

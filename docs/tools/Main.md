# Main { #main_1 }

`Main` 是由 shell 脚本 [spark-class](spark-class.md) 启动的[独立应用程序](#main)。

## 启动应用程序 { #main }

```java
void main(
  String[] argsArray)
```

!!! note
    `main` 要求给定的 `argsArray` 至少包含一个参数，且第一个参数必须是类名（`className`）。

类名为 `org.apache.spark.deploy.SparkSubmit` 时，`main` 创建一个 [SparkSubmitCommandBuilder](spark-submit/SparkSubmitCommandBuilder.md)，并用该 `SparkSubmitCommandBuilder` [构建命令](#buildCommand)。

否则，`main` 创建一个 [SparkClassCommandBuilder](SparkClassCommandBuilder.md)，并用该 `SparkClassCommandBuilder` [构建命令](#buildCommand)。

类名 | AbstractCommandBuilder
-----------|-----------------------
 `org.apache.spark.deploy.SparkSubmit` | [SparkSubmitCommandBuilder](spark-submit/SparkSubmitCommandBuilder.md)
 *其他任何类名* | [SparkClassCommandBuilder](SparkClassCommandBuilder.md)

最后，`main` 根据所运行的操作系统，在 MS Windows 上调用 `prepareWindowsCommand`，在非 Windows 上调用 [prepareBashCommand](#prepareBashCommand)。

### 构建命令 { #buildCommand }

```java
List<String> buildCommand(
  AbstractCommandBuilder builder,
  Map<String, String> env,
  boolean printLaunchCommand)
```

`buildCommand` 请求给定的 [AbstractCommandBuilder](AbstractCommandBuilder.md) [构建命令](AbstractCommandBuilder.md#buildCommand)。

启用 `printLaunchCommand` 时，`buildCommand` 会把命令打印到标准错误输出：

```text
Spark Command: [cmd]
========================================
```

!!! note "SPARK_PRINT_LAUNCH_COMMAND"
    `printLaunchCommand` 由环境变量 `SPARK_PRINT_LAUNCH_COMMAND` 控制。

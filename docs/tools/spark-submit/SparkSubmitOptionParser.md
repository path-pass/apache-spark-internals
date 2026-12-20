# SparkSubmitOptionParser { #sparksubmitoptionparser }

`SparkSubmitOptionParser` 是 [spark-submit](index.md) 命令行选项的解析器。

## 解析参数 { #parse }

```java
void parse(
  List<String> args)
```

`parse`……FIXME

---

以下情况会使用 `parse`：

* 调用 `AbstractLauncher` 的 [addSparkArg](../AbstractLauncher.md) 时
* [启动](../Main.md#main) `Main` 时
* [创建](SparkSubmitCommandBuilder.md) `SparkSubmitCommandBuilder` 以及调用它的 [buildSparkSubmitArgs](SparkSubmitCommandBuilder.md#buildSparkSubmitArgs) 时

### 处理选项 { #handle }

```java
boolean handle(
  String opt,
  String value)
```

`handle` 抛出 `UnsupportedOperationException`（由子类覆盖这一默认行为，例如 [SparkSubmitArguments](SparkSubmitArguments.md#handle)）。

## <span id="FILES"> --files { #files }

以逗号分隔的路径序列

## <span id="REMOTE"> --remote { #remote }

<!---
## 待审校

## 其他

**`spark-submit` 命令行选项**

| 命令行选项 | 说明 |
|---|---|
| `--archives` |  |
| `--class` | 要运行的主类（保存为内部属性 `mainClass`）。 |
| `--conf [prop=value]` 或 `-c [prop=value]` | 所有以 `=` 分隔的值最终都会放入 `conf`，可能覆盖已有设置。命令行中的顺序有影响。 |
| `--deploy-mode` | 内部属性 `deployMode` |
| `--driver-class-path` | `conf` 中的 `spark.driver.extraClassPath`，即 driver 的类路径 |
| `--driver-cores` |  |
| `--driver-java-options` | `conf` 中的 `spark.driver.extraJavaOptions`，即 driver 的 VM 选项 |
| `--driver-library-path` | `conf` 中的 `spark.driver.extraLibraryPath`，即 driver 的本地库路径 |
| `--driver-memory` | `conf` 中的 `spark.driver.memory` |
| `--exclude-packages` |  |
| `--executor-cores` |  |
| `--executor-memory` |  |
| `--files` |  |
| `--help` 或 `-h` | 该选项会被添加到 `sparkArgs` |
| `--jars` |  |
| `--keytab` |  |
| `--kill` | 该选项及其值会被添加到 `sparkArgs` |
| `--master` | 内部属性 `master` |
| `--name` |  |
| `--num-executors` |  |
| `--packages` |  |
| `--principal` |  |
| `--properties-file [FILE]` | 内部属性 `propertiesFile`。参见[自定义 Spark 属性文件：命令行选项 `--properties-file`](index.md#properties-file)。 |
| `--proxy-user` |  |
| `--py-files` |  |
| `--queue` |  |
| `--repositories` |  |
| `--status` | 该选项及其值会被添加到 `sparkArgs` |
| `--supervise` |  |
| `--total-executor-cores` |  |
| `--usage-error` | 该选项会被添加到 `sparkArgs` |
| `--verbose` 或 `-v` |  |
| `--version` | 该选项会被添加到 `sparkArgs` |

## SparkSubmitOptionParser 的回调 { #callbacks }

子类应重写 `SparkSubmitOptionParser` 的以下回调方法，以提供相应功能。

**回调**

| 回调 | 说明 |
|---|---|
| `handle` | 解析到带参数的选项时执行。 |
| `handleUnknown` | 解析到无法识别的选项时执行。 |
| `handleExtraArgs` | 针对 `handle` 和 `handleUnknown` 回调都没有处理的命令行参数执行。 |

`SparkSubmitOptionParser` 属于 Scala 包 `org.apache.spark.launcher` 和 Maven/sbt 模块 `spark-launcher`。

!!! note

    `org.apache.spark.launcher.SparkSubmitArgumentsParser` 是一个自定义的 `SparkSubmitOptionParser`。

## 解析命令行参数：方法 `parse` { #parse }

```scala
final void parse(List<String> args)
```

`parse` 解析一组命令行参数。

每当遇到已知的命令行选项或开关（不带参数的命令行选项）时，`parse` 都会调用回调 `handle`；遇到无法识别的命令行选项时，则调用回调 `handleUnknown`。

`parse` 会一直处理命令行参数，直到回调 `handle` 或 `handleUnknown` 返回 `false`，或者所有命令行参数都已处理完。

最后，`parse` 调用回调 `handleExtraArgs`。
-->

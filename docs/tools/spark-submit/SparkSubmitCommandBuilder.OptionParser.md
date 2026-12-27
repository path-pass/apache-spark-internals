# SparkSubmitCommandBuilder.OptionParser { #sparksubmitcommandbuilderoptionparser }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`SparkSubmitCommandBuilder.OptionParser` 是 [SparkSubmitCommandBuilder](SparkSubmitCommandBuilder.md) 的内部类，也是一种 [SparkSubmitOptionParser](SparkSubmitOptionParser.md)。它解析 `spark-submit` 的命令行选项，并把结果保存到外部的 `SparkSubmitCommandBuilder` 中。

## 创建实例 { #creating-instance }

创建 `OptionParser` 需要以下参数：

* <span id="errorOnUnknownArgs"> `errorOnUnknownArgs` 标志（遇到未知选项时是否报错）

以下情况会创建 `OptionParser`：

* 使用非空的命令行参数创建 [SparkSubmitCommandBuilder](SparkSubmitCommandBuilder.md) 时（启用 `errorOnUnknownArgs`）
* `SparkSubmitCommandBuilder` 执行 `buildSparkSubmitArgs` 时（禁用 `errorOnUnknownArgs`）

## isSpecialCommand 标志 { #isSpecialCommand }

`isSpecialCommand` 表示命令行是否为特殊命令，即不需要应用程序资源的命令。初始值为 `false`。

解析到以下选项时设为 `true`：

* `--kill`
* `--status`
* `--help`
* `--usage-error`
* `--version`

## 处理已知选项 { #handle }

```java
boolean handle(
  String opt,
  String value)
```

`handle` 是 [SparkSubmitOptionParser](SparkSubmitOptionParser.md) 抽象的一部分。

`handle` 根据选项更新 `SparkSubmitCommandBuilder`：

选项 | 处理方式
-----|---------
`--master`、`--deploy-mode`、`--properties-file` | 保存到对应的字段
`--remote` | 保存到对应的字段，并启用 `isRemote` 标志
`--extra-properties-file` | 加入额外属性文件的列表
`--load-spark-defaults` | 启用 `loadSparkDefaults` 标志
`--driver-memory`、`--driver-java-options`、`--driver-library-path`、`--driver-class-path`、`--driver-default-class-path` | 转换为对应的 `spark.driver.*` 配置属性
`--conf` | 保存为配置属性。格式不是 `key=value` 时抛出异常
`--class` | 保存为主类。如果是 Spark shell 等特殊的类，允许混用 `spark-submit` 选项和传给 shell 的参数，并设置对应的应用程序资源（例如 `spark-shell`）
其他选项 | 以规范的选项名（例如 `-v` 变为 `--verbose`）连同值一起保留，之后传给 `SparkSubmit`

`handle` 始终返回 `true`，表示继续解析。

## 处理未知选项 { #handleUnknown }

```java
boolean handleUnknown(
  String opt)
```

`handleUnknown` 是 [SparkSubmitOptionParser](SparkSubmitOptionParser.md) 抽象的一部分。

`handleUnknown` 依次判断以下情况：

1. 允许混用参数时，把它加入应用程序的参数，并继续解析
2. 运行示例时（`run-example`），把它当作示例的类名（必要时补上 `org.apache.spark.examples.` 前缀），并停止解析
3. 启用了 [errorOnUnknownArgs](#errorOnUnknownArgs) 时，把它当作应用程序资源，并停止解析。如果它以 `-` 开头，或已经设置了应用程序资源，则抛出异常
4. 其他情况下忽略它，并继续解析

## 处理其余参数 { #handleExtraArgs }

```java
void handleExtraArgs(
  List<String> extra)
```

`handleExtraArgs` 是 [SparkSubmitOptionParser](SparkSubmitOptionParser.md) 抽象的一部分。

`handleExtraArgs` 把停止解析后剩余的参数全部加入应用程序的参数。

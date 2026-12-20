# SparkFiles { #sparkfiles }

`SparkFiles` 是一个工具，用于处理通过 [SparkContext.addFile](SparkContext.md#addFile) 添加的文件。

## <span id="get"> 已添加文件的绝对路径 { #absolute-path-of-added-file }

```scala
get(
  filename: String): String
```

`get` 获取给定文件在[根目录](#getRootDirectory)中的绝对路径。

## <span id="getRootDirectory"> 根目录 { #root-directory }

```scala
getRootDirectory(): String
```

`getRootDirectory` 从当前 `SparkEnv` 获取 [driverTmpDir](SparkEnv.md#driverTmpDir)（如果已定义）；否则默认使用当前目录（`.`）。

以下情况会使用 `getRootDirectory`：

* 调用 `SparkContext` 的 [addFile](SparkContext.md#addFile) 时
* 调用 `Executor` 的 [updateDependencies](executor/Executor.md#updateDependencies) 时
* 使用 `SparkFiles` 工具[获取文件的绝对路径](#get)时

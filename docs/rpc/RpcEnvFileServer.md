# RpcEnvFileServer

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

*RpcEnvFileServer* 是对 [RpcEnv](RpcEnv.md) 文件服务器的[抽象](#contract)，driver 用它向 executor 提供本地文件系统中的文件、jar 和目录。

可以通过 [RpcEnv](RpcEnv.md) 的 `fileServer` 获取 `RpcEnvFileServer`。

## 契约 { #contract }

方法 | 说明
-----|-----
<span id="addFile"> `addFile` | 添加一个文件，返回访问它的 URI。用于 [SparkContext.addFile](../SparkContext.md#addFile)
<span id="addJar"> `addJar` | 添加一个 jar，返回访问它的 URI。用于 [SparkContext](../SparkContext.md) 的 `addJar`
<span id="addDirectory"> `addDirectory` | 以给定的 URI 前缀添加一个目录，返回该目录的根 URI。前缀不能是 `/files` 或 `/jars`
<span id="addDirectoryIfAbsent"> `addDirectoryIfAbsent` | 与 `addDirectory` 相同，但 URI 前缀已注册时，保留原来的目录
<span id="removeFile"> `removeFile` | 取消一个文件的注册（不删除文件本身）
<span id="removeJar"> `removeJar` | 取消一个 jar 的注册（不删除文件本身）

创建 [SparkContext](../SparkContext.md) 时，如果设置了 REPL 的类输出目录，会用 `addDirectory` 以 `/classes` 为前缀提供该目录。

Spark SQL 的 `ArtifactManager` 用 `addDirectoryIfAbsent` 提供 artifact 的根目录，并在清理时使用 `removeFile` 和 `removeJar`。

## 实现 { #implementations }

* <span id="NettyStreamManager"> `NettyStreamManager`（用于 [NettyRpcEnv](NettyRpcEnv.md)）

`NettyStreamManager` 返回的 URI 形式如下：

内容 | URI
-----|----
文件 | `spark://[host]:[port]/files/[文件名]`
jar | `spark://[host]:[port]/jars/[文件名]`
目录 | `spark://[host]:[port]/[前缀]`

规范路径（canonical path）不同的文件（或 jar）如果文件名相同，不能重复添加，否则抛出 `IllegalArgumentException`。

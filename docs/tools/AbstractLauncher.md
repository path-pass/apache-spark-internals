# AbstractLauncher { #abstractlauncher }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`AbstractLauncher` 是[启动器](#implementations)的[抽象](#contract)，用于在代码中配置并启动 Spark 应用程序。

`AbstractLauncher` 是一个 Java 抽象类，属于公共 API。

## 契约 { #contract }

### 启动应用程序 { #startApplication }

```java
SparkAppHandle startApplication(
  SparkAppHandle.Listener... listeners) throws IOException
```

启动 Spark 应用程序，并返回用于监控和控制它的 `SparkAppHandle`。

返回的 `SparkAppHandle` 假定应用程序在其生命周期内只创建一个 [SparkContext](../SparkContext.md)。

## 实现 { #implementations }

* [SparkLauncher](SparkLauncher.md)：在子进程中启动
* <span id="InProcessLauncher"> `InProcessLauncher`：在当前 JVM 进程中启动

## SparkSubmitCommandBuilder { #builder }

`AbstractLauncher` 创建时，会创建一个 [SparkSubmitCommandBuilder](spark-submit/SparkSubmitCommandBuilder.md)。下列方法设置的参数都保存在其中。

## 配置应用程序 { #methods }

以下方法都返回启动器自身，因此可以链式调用。

方法 | 说明
-----|-----
<span id="setMaster"> `setMaster` | 设置 master URL
<span id="setRemote"> `setRemote` | 设置 Spark Connect 的远程 URL
<span id="setDeployMode"> `setDeployMode` | 设置部署模式
<span id="setAppName"> `setAppName` | 设置应用程序名称
<span id="setAppResource"> `setAppResource` | 设置主要的应用程序资源（jar 或 Python 脚本）
<span id="setMainClass"> `setMainClass` | 设置 Java 或 Scala 应用程序的主类
<span id="setConf"> `setConf` | 设置一个配置属性（名称必须以 `spark.` 开头）
<span id="setPropertiesFile"> `setPropertiesFile` | 设置属性文件
<span id="addJar"> `addJar` | 添加一个 jar
<span id="addFile"> `addFile` | 添加一个文件
<span id="addPyFile"> `addPyFile` | 添加一个 Python 文件（py、zip 或 egg）
<span id="addAppArgs"> `addAppArgs` | 添加传给应用程序的命令行参数
<span id="addSparkArg"> `addSparkArg` | 添加传给 `spark-submit` 的参数
<span id="setVerbose"> `setVerbose` | 启用详细输出

!!! warning

    为了向前兼容，`addSparkArg` 允许未知的参数，因此有可能生成无效的命令。

# SparkConf { #sparkconf }

`SparkConf` 实现了 `Serializable` 接口（[Java]({{ java.api }}/java/io/Serializable.html)）。

## 创建实例 { #creating-instance }

创建 `SparkConf` 需要以下参数：

* [loadDefaults](#loadDefaults) 标志

### <span id="loadDefaults"> loadDefaults 标志 { #loaddefaults-flag }

[创建](#creating-instance) `SparkConf` 时可以传入 `loadDefaults` 标志。

默认：`true`

当该标志为 `true` 时，`SparkConf` 会在[创建](#creating-instance)时[加载 Spark 属性](#loadFromSystemProperties)（禁用 `silent` 标志）。

## <span id="getAllWithPrefix"> getAllWithPrefix { #getallwithprefix }

```scala
getAllWithPrefix(
  prefix: String): Array[(String, String)]
```

`getAllWithPrefix` 从 getAll 的返回结果中收集以给定 `prefix` 开头的键。

最后，`getAllWithPrefix` 从这些键中去掉给定的 `prefix`。

---

以下情况会使用 `getAllWithPrefix`：

* 调用 `SparkConf` 的 [getExecutorEnv](#getExecutorEnv)（前缀 `spark.executorEnv.`）和 fillMissingMagicCommitterConfsIfNeeded（前缀 `spark.hadoop.fs.s3a.bucket.`）时
* 从 `ExecutorPluginContainer` 获取 [executorPlugins](plugins/ExecutorPluginContainer.md#executorPlugins)（前缀 `spark.plugins.internal.conf.`）时
* 调用 `ResourceUtils` 的 [parseResourceRequest](stage-level-scheduling/ResourceUtils.md)、[listResourceIds](stage-level-scheduling/ResourceUtils.md#listResourceIds)、[addTaskResourceRequests](stage-level-scheduling/ResourceUtils.md#addTaskResourceRequests)、[parseResourceRequirements](stage-level-scheduling/ResourceUtils.md#parseResourceRequirements) 时
* 调用 `SortShuffleManager` 的 [loadShuffleExecutorComponents](shuffle/SortShuffleManager.md#loadShuffleExecutorComponents)（前缀 `spark.shuffle.plugin.__config__.`）时
* 调用 `ServerInfo` 的 `addFilters` 时

## <span id="loadFromSystemProperties"> 加载 Spark 属性 { #loading-spark-properties }

```scala
loadFromSystemProperties(
  silent: Boolean): SparkConf
```

`loadFromSystemProperties` 把所有以 `spark.` 为前缀的系统属性记录到这个 `SparkConf` 中。

!!! tip "静默加载系统属性"

    可以用以下方式静默加载系统属性：

    ```scala
    new SparkConf(loadDefaults = false).loadFromSystemProperties(silent = true)
    ```

---

以下情况会使用 `loadFromSystemProperties`：

* [创建](#creating-instance) `SparkConf`（且启用了 [loadDefaults](#loadDefaults)）时
* 创建 `SparkHadoopUtil` 时

## <span id="spark.executorEnv"> Executor 设置 { #executor-settings }

`SparkConf` 使用前缀 `spark.executorEnv.` 表示 executor 设置。

### <span id="getExecutorEnv"> getExecutorEnv { #getexecutorenv }

```scala
getExecutorEnv: Seq[(String, String)]
```

`getExecutorEnv` [获取](#getAllWithPrefix)所有以 [spark.executorEnv.](#spark.executorEnv) 为前缀的设置。

---

以下情况会使用 `getExecutorEnv`：

* [创建](SparkContext.md) `SparkContext`（并获取 [executorEnvs](SparkContext.md)）时

### <span id="setExecutorEnv"> setExecutorEnv { #setexecutorenv }

```scala
setExecutorEnv(
  variables: Array[(String, String)]): SparkConf
setExecutorEnv(
  variables: Seq[(String, String)]): SparkConf
setExecutorEnv(
  variable: String, value: String): SparkConf
```

`setExecutorEnv` 为给定的各个键值对中的键加上 [spark.executorEnv.](#spark.executorEnv) 前缀，然后设置相应的环境变量。

---

以下情况会使用 `setExecutorEnv`：

* 调用 `SparkContext` 的 [updatedConf](SparkContext.md) 时

## 日志 { #logging }

为 `org.apache.spark.SparkConf` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.SparkConf=ALL
```

参见[日志](spark-logging.md)。

<!---
## 待审校

每个用户程序都从创建一个 `SparkConf` 实例开始。它保存要连接的 `master URL`（`spark.master`）、Spark 应用程序的名称（之后显示在 [Web UI](webui/index.md) 中，并成为 `spark.app.name`），以及正常运行所需的其他 Spark 属性。`SparkConf` 实例可用于创建 [SparkContext](SparkContext.md)。

!!! tip

    使用 `--conf spark.logConf=true` 启动 [Spark shell](tools/spark-shell.md)，即可在 SparkContext 启动时以 INFO 级别记录生效的 Spark 配置。

    ```
    $ ./bin/spark-shell --conf spark.logConf=true
    ...
    15/10/19 17:13:49 INFO SparkContext: Running Spark version 1.6.0-SNAPSHOT
    15/10/19 17:13:49 INFO SparkContext: Spark configuration:
    spark.app.name=Spark shell
    spark.home=/Users/jacek/dev/oss/spark
    spark.jars=
    spark.logConf=true
    spark.master=local[*]
    spark.repl.class.uri=http://10.5.10.20:64055
    spark.submit.deployMode=client
    ...
    ```

    SparkContext 初始化完成后，使用 `sc.getConf.toDebugString` 可以得到更详细的输出。

可以按如下方式在 [Spark shell](tools/spark-shell.md) 中查询 Spark 属性的值：

```text
scala> sc.getConf.getOption("spark.local.dir")
res0: Option[String] = None

scala> sc.getConf.getOption("spark.app.name")
res1: Option[String] = Some(Spark shell)

scala> sc.getConf.get("spark.master")
res2: String = local[*]
```

## 设置 Spark 属性

Spark 应用程序会在以下位置查找 Spark 属性（按配置优先级从低到高排列）：

* `conf/spark-defaults.conf`：包含默认 Spark 属性的配置文件。参见 [spark-defaults.conf](spark-properties.md#spark-defaults-conf)。
* `--conf` 或 `-c`：[spark-submit](tools/spark-submit/index.md) 使用的命令行选项（底层使用 `spark-submit` 或 `spark-class` 的其他 shell 脚本也适用，例如 `spark-shell`）
* `SparkConf`

## 默认配置 { #default-configuration }

执行以下代码时，会创建默认的 Spark 配置：

```scala
import org.apache.spark.SparkConf
val conf = new SparkConf
```

它只是加载 `spark.*` 系统属性。

可以使用 `conf.toDebugString` 或 `conf.getAll` 打印已加载的 `spark.*` 系统属性。

```scala
scala> conf.getAll
res0: Array[(String, String)] = Array((spark.app.name,Spark shell), (spark.jars,""), (spark.master,local[*]), (spark.submit.deployMode,client))

scala> conf.toDebugString
res1: String =
spark.app.name=Spark shell
spark.jars=
spark.master=local[*]
spark.submit.deployMode=client

scala> println(conf.toDebugString)
spark.app.name=Spark shell
spark.jars=
spark.master=local[*]
spark.submit.deployMode=client
```

## Spark 应用程序的唯一标识符：方法 getAppId { #getAppId }

```scala
getAppId: String
```

getAppId 返回配置属性 [spark.app.id](configuration-properties.md#spark.app.id) 的值；如果未设置，则抛出 `NoSuchElementException`。

以下情况会使用 getAppId：

* 调用 NettyBlockTransferService 的 [init](storage/NettyBlockTransferService.md#init) 时（同时创建一个 [NettyBlockRpcServer](storage/NettyBlockRpcServer.md#creating-instance)，并[保存该标识符供以后使用](storage/NettyBlockTransferService.md)）

* 在非本地模式下[创建](executor/Executor.md#creating-instance) Executor，并[请求 `BlockManager` 初始化](storage/BlockManager.md#initialize)时

## 方法 getAvroSchema { #getAvroSchema }

```scala
getAvroSchema: Map[Long, String]
```

getAvroSchema 从 [getAll](#getAll) 中取出所有以 *avro.schema* 为前缀的配置属性，然后……FIXME

创建 KryoSerializer 并初始化 avroSchemas 时，会使用 getAvroSchema。
-->

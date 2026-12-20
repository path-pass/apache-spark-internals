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

`getAllWithPrefix` 从 [getAll](#getAll) 的返回结果中收集以给定 `prefix` 开头的键。

最后，`getAllWithPrefix` 从这些键中去掉给定的 `prefix`。

---

以下情况会使用 `getAllWithPrefix`：

* 调用 `SparkConf` 的 [getExecutorEnv](#getExecutorEnv)（前缀 `spark.executorEnv.`）和 [fillMissingMagicCommitterConfsIfNeeded](#fillMissingMagicCommitterConfsIfNeeded)（前缀 `spark.hadoop.fs.s3a.bucket.`）时
* 从 `ExecutorPluginContainer` 获取 [executorPlugins](plugins/ExecutorPluginContainer.md#executorPlugins)（前缀 `spark.plugins.internal.conf.`）时
* 调用 `ResourceUtils` 的 [parseResourceRequest](stage-level-scheduling/ResourceUtils.md#parseResourceRequest)、[listResourceIds](stage-level-scheduling/ResourceUtils.md#listResourceIds)、[addTaskResourceRequests](stage-level-scheduling/ResourceUtils.md#addTaskResourceRequests)、[parseResourceRequirements](stage-level-scheduling/ResourceUtils.md#parseResourceRequirements) 时
* 调用 `SortShuffleManager` 的 [loadShuffleExecutorComponents](shuffle/SortShuffleManager.md#loadShuffleExecutorComponents)（前缀 `spark.shuffle.plugin.__config__.`）时
* 调用 `ServerInfo` 的 `addFilters` 时

## <span id="loadFromSystemProperties"> 加载 Spark 属性 { #loading-spark-properties }

```scala
loadFromSystemProperties(
  silent: Boolean): SparkConf
```

`loadFromSystemProperties` 把所有以 `spark.` 为前缀的系统属性[记录](#set)到这个 `SparkConf` 中。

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

* [创建](SparkContext.md) `SparkContext`（并获取 [executorEnvs](SparkContext.md#executorEnvs)）时

### <span id="setExecutorEnv"> setExecutorEnv { #setexecutorenv }

```scala
setExecutorEnv(
  variables: Array[(String, String)]): SparkConf
setExecutorEnv(
  variables: Seq[(String, String)]): SparkConf
setExecutorEnv(
  variable: String, value: String): SparkConf
```

`setExecutorEnv` 为给定的各个键值对中的键加上 [spark.executorEnv.](#spark.executorEnv) 前缀，然后[设置](#set)相应的环境变量。

---

以下情况会使用 `setExecutorEnv`：

* 调用 `SparkContext` 的 [updatedConf](SparkContext.md#updatedConf) 时

## 日志 { #logging }

为 `org.apache.spark.SparkConf` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.SparkConf=ALL
```

参见[日志](spark-logging.md)。

<!---
## Review Me

Every user program starts with creating an instance of `SparkConf` that holds the `master URL` to connect to (`spark.master`), the name for your Spark application (that is later displayed in [web UI](webui/index.md) and becomes `spark.app.name`) and other Spark properties required for proper runs. The instance of `SparkConf` can be used to create [SparkContext](SparkContext.md).

!!! tip

    Start [Spark shell](tools/spark-shell.md) with `--conf spark.logConf=true` to log the effective Spark configuration as INFO when SparkContext is started.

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

    Use `sc.getConf.toDebugString` to have a richer output once SparkContext has finished initializing.

You can query for the values of Spark properties in [Spark shell](tools/spark-shell.md) as follows:

```text
scala> sc.getConf.getOption("spark.local.dir")
res0: Option[String] = None

scala> sc.getConf.getOption("spark.app.name")
res1: Option[String] = Some(Spark shell)

scala> sc.getConf.get("spark.master")
res2: String = local[*]
```

## Setting up Spark Properties

There are the following places where a Spark application looks for Spark properties (in the order of importance from the least important to the most important):

* `conf/spark-defaults.conf` - the configuration file with the default Spark properties. Read [spark-defaults.conf](spark-properties.md#spark-defaults-conf).
* `--conf` or `-c` - the command-line option used by [spark-submit](tools/spark-submit/index.md) (and other shell scripts that use `spark-submit` or `spark-class` under the covers, e.g. `spark-shell`)
* `SparkConf`

## Default Configuration { #default-configuration }

The default Spark configuration is created when you execute the following code:

```scala
import org.apache.spark.SparkConf
val conf = new SparkConf
```

It simply loads `spark.*` system properties.

You can use `conf.toDebugString` or `conf.getAll` to have the `spark.*` system properties loaded printed out.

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

## Unique Identifier of Spark Application -- getAppId Method { #getAppId }

```scala
getAppId: String
```

getAppId returns the value of [spark.app.id](configuration-properties.md#spark.app.id) configuration property or throws a `NoSuchElementException` if not set.

getAppId is used when:

* NettyBlockTransferService is requested to [init](storage/NettyBlockTransferService.md#init) (and creates a [NettyBlockRpcServer](storage/NettyBlockRpcServer.md#creating-instance) as well as [saves the identifier for later use](storage/NettyBlockTransferService.md)).

* Executor [is created](executor/Executor.md#creating-instance) (in non-local mode and [requests `BlockManager` to initialize](storage/BlockManager.md#initialize)).

## getAvroSchema Method { #getAvroSchema }

```scala
getAvroSchema: Map[Long, String]
```

getAvroSchema takes all *avro.schema*-prefixed configuration properties from [getAll](#getAll) and...FIXME

getAvroSchema is used when KryoSerializer is created (and initializes avroSchemas).
-->

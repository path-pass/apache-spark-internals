---
title: spark-submit
---

# Shell 脚本 spark-submit { #spark-submit-shell-script }

shell 脚本 `spark-submit` 用于管理 Spark 应用程序。

`spark-submit` 是 [SparkSubmit](SparkSubmit.md) 的命令行前端。

## 命令行选项 { #options }

### archives { #archives }

* 命令行选项：`--archives`
* 内部属性：`archives`

### deploy-mode { #deploy-mode }

部署模式

* 命令行选项：`--deploy-mode`
* Spark 属性：`spark.submit.deployMode`
* 环境变量：`DEPLOY_MODE`
* 内部属性：`deployMode`

### driver-class-path { #driver-class-path }

```text
--driver-class-path
```

传给 driver JVM 的额外类路径条目（例如 jar 和目录）。

命令行选项 `--driver-class-path` 设置要添加到 driver JVM 的额外类路径条目（例如 jar 和目录）。

!!! tip
    在 `client` 部署模式下，请使用 `--driver-class-path`（而不是 [SparkConf](../../SparkConf.md)），以确保这些条目被设置到 CLASSPATH 中。
    
    `client` 部署模式下，driver 与 `spark-submit` 使用同一个 JVM。

内部属性：`driverExtraClassPath`

Spark 属性：[spark.driver.extraClassPath](../../driver.md)

!!! note
    命令行选项（例如 `--driver-class-path`）的优先级高于 Spark 属性文件中对应的 Spark 设置（例如 `spark.driver.extraClassPath`）。因此，可以在命令行上用命令行选项覆盖 Spark 设置，从而控制最终的设置。

### driver-cores { #driver-cores }

```text
--driver-cores NUM
```

命令行选项 `--driver-cores` 在 `cluster` 部署模式下把 [driver](../../driver.md) 的核数设为 `NUM`。

Spark 属性：[spark.driver.cores](../../driver.md#spark_driver_cores)

!!! note
    只适用于 `cluster` 部署模式（即 driver 在 `spark-submit` 之外运行时）。

内部属性：`driverCores`

### properties-file { #properties-file }

```text
--properties-file [FILE]
```

命令行选项 `--properties-file` 设置文件 `FILE` 的路径，Spark 会从该文件加载额外的 [Spark 属性](../../spark-properties.md)。

!!! note
    Spark 默认使用 [conf/spark-defaults.conf](../../spark-properties.md#spark-defaults-conf)。

### queue { #queue }

```text
--queue QUEUE_NAME
```

YARN 资源队列

* Spark 属性：`spark.yarn.queue`
* 内部属性：`queue`

### version { #version }

命令行选项：`--version`

```text
$ ./bin/spark-submit --version
Welcome to
      ____              __
     / __/__  ___ _____/ /__
    _\ \/ _ \/ _ `/ __/  '_/
   /___/ .__/\_,_/_/ /_/\_\   version 2.1.0-SNAPSHOT
      /_/

Branch master
Compiled by user jacek on 2016-09-30T07:08:39Z
Revision 1fad5596885aab8b32d2307c0edecbae50d5bd7a
Url https://github.com/apache/spark.git
Type --help for more information.
```

## SPARK_PRINT_LAUNCH_COMMAND { #SPARK_PRINT_LAUNCH_COMMAND }

环境变量 [SPARK_PRINT_LAUNCH_COMMAND](../../tips-and-tricks/index.md#SPARK_PRINT_LAUNCH_COMMAND) 可以把完整的 Spark 命令打印到标准输出。

```text
$ SPARK_PRINT_LAUNCH_COMMAND=1 ./bin/spark-shell
Spark Command: /Library/Ja...
```

<!---
## 待审校

| `--conf` | | | | `sparkProperties`
| `--driver-java-options` | `spark.driver.extraJavaOptions` | | driver 的 JVM 选项 | `driverExtraJavaOptions`
| `--driver-library-path` | `spark.driver.extraLibraryPath` | | driver 的本地库路径 | `driverExtraLibraryPath`
| <span id="driver-memory"></span> `--driver-memory` | <span id="spark_driver_memory"></span> `spark.driver.memory` | `SPARK_DRIVER_MEMORY` | driver 的内存 | `driverMemory`
| `--exclude-packages` | `spark.jars.excludes` | | | `packagesExclusions`
| `--executor-cores` | `spark.executor.cores` | `SPARK_EXECUTOR_CORES` | executor 的 CPU 核数 | `executorCores`
| <span id="executor-memory"></span> `--executor-memory` | <span id="spark.executor.memory"></span> `spark.executor.memory` | `SPARK_EXECUTOR_MEMORY` | executor 的内存 | `executorMemory`
| `--files` | `spark.files` | | | `files`
| `ivyRepoPath` | `spark.jars.ivy` | | |
| `--jars` | `spark.jars` | | | `jars`
| `--keytab` | `spark.yarn.keytab` | | | `keytab`
| `--kill` | | | 设置 `submissionToKill`，并将 `action` 设为 `KILL` |
| `--master` | `spark.master` | `MASTER` | master URL。默认为 `local[*]` | `master`
| `--class` | | | | `mainClass`
| `--name` | `spark.app.name` | `SPARK_YARN_APP_NAME`（仅 YARN） | 没有通过其他方式设置时，使用 `mainClass` 或 `primaryResource` 所在的目录 | `name`
| `--num-executors` | [spark.executor.instances](../../executor/Executor.md) | | | `numExecutors`
| <span id="packages"></span> `--packages` | `spark.jars.packages` | | | `packages`
| `--principal` | `spark.yarn.principal` | | | `principal`
| `--properties-file` | `spark.yarn.principal` | | | `propertiesFile`
| `--proxy-user` | | | | `proxyUser`
| `--py-files` | | | | `pyFiles`
| `--repositories` | | | | `repositories`
| `--status` | | | 设置 `submissionToRequestStatusFor`，并将 `action` 设为 `REQUEST_STATUS` |
| `--supervise` | | | | `supervise`
| `--total-executor-cores` | `spark.cores.max` | | | `totalExecutorCores`
| `--verbose` | | | | `verbose`
| `--help` | | | `printUsageAndExit(0)` |

## 避免使用 scala.App

在 Scala 中，应避免让 Spark 应用程序的主类继承 `scala.App` 特质，原因参见 [SPARK-4170 Closure problems when running Scala app that "extends App"](https://issues.apache.org/jira/browse/SPARK-4170)。

## 命令行选项

执行 `spark-submit --help` 可以查看支持的命令行选项。

```
➜  spark git:(master) ✗ ./bin/spark-submit --help
Usage: spark-submit [options] <app jar | python file> [app arguments]
Usage: spark-submit --kill [submission ID] --master [spark://...]
Usage: spark-submit --status [submission ID] --master [spark://...]
Usage: spark-submit run-example [options] example-class [example args]

Options:
  --master MASTER_URL         spark://host:port, mesos://host:port, yarn, or local.
  --deploy-mode DEPLOY_MODE   Whether to launch the driver program locally ("client") or
                              on one of the worker machines inside the cluster ("cluster")
                              (Default: client).
  --class CLASS_NAME          Your application's main class (for Java / Scala apps).
  --name NAME                 A name of your application.
  --jars JARS                 Comma-separated list of local jars to include on the driver
                              and executor classpaths.
  --packages                  Comma-separated list of maven coordinates of jars to include
                              on the driver and executor classpaths. Will search the local
                              maven repo, then maven central and any additional remote
                              repositories given by --repositories. The format for the
                              coordinates should be groupId:artifactId:version.
  --exclude-packages          Comma-separated list of groupId:artifactId, to exclude while
                              resolving the dependencies provided in --packages to avoid
                              dependency conflicts.
  --repositories              Comma-separated list of additional remote repositories to
                              search for the maven coordinates given with --packages.
  --py-files PY_FILES         Comma-separated list of .zip, .egg, or .py files to place
                              on the PYTHONPATH for Python apps.
  --files FILES               Comma-separated list of files to be placed in the working
                              directory of each executor.

  --conf PROP=VALUE           Arbitrary Spark configuration property.
  --properties-file FILE      Path to a file from which to load extra properties. If not
                              specified, this will look for conf/spark-defaults.conf.

  --driver-memory MEM         Memory for driver (e.g. 1000M, 2G) (Default: 1024M).
  --driver-java-options       Extra Java options to pass to the driver.
  --driver-library-path       Extra library path entries to pass to the driver.
  --driver-class-path         Extra class path entries to pass to the driver. Note that
                              jars added with --jars are automatically included in the
                              classpath.

  --executor-memory MEM       Memory per executor (e.g. 1000M, 2G) (Default: 1G).

  --proxy-user NAME           User to impersonate when submitting the application.
                              This argument does not work with --principal / --keytab.

  --help, -h                  Show this help message and exit.
  --verbose, -v               Print additional debug output.
  --version,                  Print the version of current Spark.

 Spark standalone with cluster deploy mode only:
  --driver-cores NUM          Cores for driver (Default: 1).

 Spark standalone or Mesos with cluster deploy mode only:
  --supervise                 If given, restarts the driver on failure.
  --kill SUBMISSION_ID        If given, kills the driver specified.
  --status SUBMISSION_ID      If given, requests the status of the driver specified.

 Spark standalone and Mesos only:
  --total-executor-cores NUM  Total cores for all executors.

 Spark standalone and YARN only:
  --executor-cores NUM        Number of cores per executor. (Default: 1 in YARN mode,
                              or all available cores on the worker in standalone mode)

 YARN-only:
  --driver-cores NUM          Number of cores used by the driver, only in cluster mode
                              (Default: 1).
  --queue QUEUE_NAME          The YARN queue to submit to (Default: "default").
  --num-executors NUM         Number of executors to launch (Default: 2).
  --archives ARCHIVES         Comma separated list of archives to be extracted into the
                              working directory of each executor.
  --principal PRINCIPAL       Principal to be used to login to KDC, while running on
                              secure HDFS.
  --keytab KEYTAB             The full path to the file that contains the keytab for the
                              principal specified above. This keytab will be copied to
                              the node running the Application Master via the Secure
                              Distributed Cache, for renewing the login tickets and the
                              delegation tokens periodically.
```

* `--class`
* `--conf` 或 `-c`
* `--deploy-mode`（参见[部署模式](#deploy-mode)）
* `--driver-class-path`（参见[命令行选项 `--driver-class-path`](#driver-class-path)）
* `--driver-cores`（参见[集群部署模式下的 driver 核数](#driver-cores)）
* `--driver-java-options`
* `--driver-library-path`
* `--driver-memory`
* `--executor-memory`
* `--files`
* `--jars`
* `--kill`，仅用于 Standalone 集群模式
* `--master`
* `--name`
* `--packages`
* `--exclude-packages`
* `--properties-file`（参见[自定义 Spark 属性文件](#properties-file)）
* `--proxy-user`
* `--py-files`
* `--repositories`
* `--status`，仅用于 Standalone 集群模式
* `--total-executor-cores`

开关列表，即不带参数的命令行选项：

* `--help` 或 `-h`
* `--supervise`，仅用于 Standalone 集群模式
* `--usage-error`
* `--verbose` 或 `-v`（参见详细模式）
* `--version`（参见[版本](#version)）

## 环境变量

未指定命令行选项时，会参考以下环境变量：

* `MASTER`，对应 `--master`
* `SPARK_DRIVER_MEMORY`，对应 `--driver-memory`
* `SPARK_EXECUTOR_MEMORY`（参见 SparkContext 文档中的[环境变量](../../SparkContext.md)）
* `SPARK_EXECUTOR_CORES`
* `DEPLOY_MODE`
* `SPARK_YARN_APP_NAME`
* `_SPARK_CMD_USAGE`

## 外部包与自定义仓库

`spark-submit` 工具支持用 `--packages` 以 Maven 坐标指定外部包，并用 `--repositories` 指定自定义仓库。

```
./bin/spark-submit \
  --packages my:awesome:package \
  --repositories s3n://$aws_ak:$aws_sak@bucket/path/to/repo
```
-->

# Spark 属性与 spark-defaults.conf 属性文件 { #spark-properties-and-spark-defaultsconf-properties-file }

*Spark 属性* 用于调整 Spark 应用程序的执行环境。

默认的 Spark 属性文件是 <<spark-defaults-conf, `$SPARK_HOME/conf/spark-defaults.conf`>>，也可以通过 `spark-submit` 的命令行选项 spark-submit/index.md#properties-file[--properties-file] 指定其他属性文件。

.环境变量
[options="header",width="100%"]
|===
| 环境变量 | 默认值 | 说明
| `SPARK_CONF_DIR` | `$\{SPARK_HOME}/conf` | Spark 的配置目录（包含 `spark-defaults.conf`）
|===

TIP: 参阅 Apache Spark 官方文档 [Spark Configuration](http://spark.apache.org/docs/latest/configuration.html)。

=== [[spark-defaults-conf]] `spark-defaults.conf` -- 默认 Spark 属性文件

`spark-defaults.conf`（位于 `SPARK_CONF_DIR` 或 `$SPARK_HOME/conf` 下）是用于保存 Spark 应用程序属性的默认属性文件。

NOTE: `spark-defaults.conf` 由 spark-AbstractCommandBuilder.md#loadPropertiesFile[AbstractCommandBuilder 的内部方法 `loadPropertiesFile`] 加载。

=== [[getDefaultPropertiesFile]] 计算默认 Spark 属性文件的路径 -- `Utils.getDefaultPropertiesFile` 方法

[source, scala]
----
getDefaultPropertiesFile(env: Map[String, String] = sys.env): String
----

`getDefaultPropertiesFile` 计算 `spark-defaults.conf` 属性文件的绝对路径，该文件位于环境变量 `SPARK_CONF_DIR` 指定的目录中，或者位于 `$SPARK_HOME/conf` 目录中。

NOTE: `getDefaultPropertiesFile` 属于 `private[spark]` 对象 `org.apache.spark.util.Utils`。

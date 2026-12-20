# 在 Windows 上运行 Spark 应用程序 { #running-spark-applications-on-windows }

总体而言，在 Windows 上运行 Spark 应用程序与在 Linux、macOS 等其他操作系统上运行没有区别。

!!! note
    Spark 应用程序可以是 [spark-shell](../tools/spark-shell.md)，也可以是你自己编写的 Spark 应用程序。

操作系统之间真正重要的差别在于 Apache Hadoop，Spark 在内部用它访问文件系统。

由于 Hadoop 与 Windows 上不兼容 POSIX 的 NTFS 文件系统的交互方式，在 Windows 上可能会遇到一些小问题。

!!! note
    开发或运行 Spark 应用程序并不需要安装 Apache Hadoop。

!!! tip
    请阅读 Apache Hadoop 项目的 [Problems running Hadoop on Windows](https://cwiki.apache.org/confluence/display/HADOOP2/WindowsProblems)。

其中一个臭名昭著的问题是运行 Spark Shell 时出现的 `java.io.IOException`。下面是 Windows 10 上 Spark 2.0.2 的堆栈跟踪，你遇到的行号可能不同。

```text
16/12/26 21:34:11 ERROR Shell: Failed to locate the winutils binary in the hadoop binary path
java.io.IOException: Could not locate executable null\bin\winutils.exe in the Hadoop binaries.
  at org.apache.hadoop.util.Shell.getQualifiedBinPath(Shell.java:379)
  at org.apache.hadoop.util.Shell.getWinUtilsPath(Shell.java:394)
  at org.apache.hadoop.util.Shell.<clinit>(Shell.java:387)
  at org.apache.hadoop.hive.conf.HiveConf$ConfVars.findHadoopBinary(HiveConf.java:2327)
  at org.apache.hadoop.hive.conf.HiveConf$ConfVars.<clinit>(HiveConf.java:365)
  at org.apache.hadoop.hive.conf.HiveConf.<clinit>(HiveConf.java:105)
  at java.lang.Class.forName0(Native Method)
  at java.lang.Class.forName(Class.java:348)
  at org.apache.spark.util.Utils$.classForName(Utils.scala:228)
  at org.apache.spark.sql.SparkSession$.hiveClassesArePresent(SparkSession.scala:963)
  at org.apache.spark.repl.Main$.createSparkSession(Main.scala:91)
```

!!! note
    你需要拥有本机的管理员权限。
    以下所有命令都必须在以管理员身份运行的命令行窗口（`cmd`）中执行，即启动 `cmd` 时选择 **Run as administrator**（以管理员身份运行）。

从 GitHub 仓库 [steveloughran/winutils](https://github.com/steveloughran/winutils) 下载二进制文件 `winutils.exe`。

!!! note
    选择编译该 Spark 发行版时所用的 Hadoop 版本，例如 Spark 2 使用 `hadoop-2.7.1`（[这里是 `winutils.exe` 的直接下载链接](https://github.com/steveloughran/winutils/blob/master/hadoop-2.7.1/bin/winutils.exe)）。

把 `winutils.exe` 保存到你选择的目录（例如 `c:\hadoop\bin`）。

把 `HADOOP_HOME` 设置为 `winutils.exe` 所在 `bin` 目录的上一级目录。

```text
set HADOOP_HOME=c:\hadoop
```

按如下方式设置环境变量 `PATH`，使其包含 `%HADOOP_HOME%\bin`：

```text
set PATH=%HADOOP_HOME%\bin;%PATH%
```

!!! tip
    在控制面板中定义环境变量 `HADOOP_HOME` 和 `PATH`，这样所有 Windows 程序都会使用它们。

创建目录 `C:\tmp\hive`。

!!! note
    在 Hive 0.14.0 及更高版本中，目录 `c:\tmp\hive` 是[配置属性 `hive.exec.scratchdir`](https://cwiki.apache.org/confluence/display/Hive/Configuration+Properties#ConfigurationProperties-hive.exec.scratchdir) 的默认值，而 Spark 使用的是定制构建的 Hive 1.2.1。

    你可以按本文[修改配置属性 `hive.exec.scratchdir`](#changing-hive.exec.scratchdir) 一节的说明，把配置属性 `hive.exec.scratchdir` 改为其他目录。

在通过 **Run as administrator**（以管理员身份运行）启动的 `cmd` 中执行以下命令。

```text
winutils.exe chmod -R 777 C:\tmp\hive
```

检查权限（这是在底层执行的命令之一）：

```text
winutils.exe ls -F C:\tmp\hive
```

打开 `spark-shell` 并观察输出（可能会有几条 WARN 消息，直接忽略即可）。

作为验证步骤，执行下面这行代码以显示一个 `DataFrame` 的内容：

```text
scala> spark.range(1).withColumn("status", lit("All seems fine. Congratulations!")).show(false)
+---+--------------------------------+
|id |status                          |
+---+--------------------------------+
|0  |All seems fine. Congratulations!|
+---+--------------------------------+
```

!!! note
    启动 `spark-shell` 时出现的 WARN 消息可以忽略，它们无害。

    ```text
    16/12/26 22:05:41 WARN General: Plugin (Bundle) "org.datanucleus" is already registered. Ensure you dont have multiple JAR versions of
    the same plugin in the classpath. The URL "file:/C:/spark-2.0.2-bin-hadoop2.7/jars/datanucleus-core-3.2.10.jar" is already registered,
    and you are trying to register an identical plugin located at URL "file:/C:/spark-2.0.2-bin-hadoop2.7/bin/../jars/datanucleus-core-
    3.2.10.jar."
    16/12/26 22:05:41 WARN General: Plugin (Bundle) "org.datanucleus.api.jdo" is already registered. Ensure you dont have multiple JAR
    versions of the same plugin in the classpath. The URL "file:/C:/spark-2.0.2-bin-hadoop2.7/jars/datanucleus-api-jdo-3.2.6.jar" is already
    registered, and you are trying to register an identical plugin located at URL "file:/C:/spark-2.0.2-bin-
    hadoop2.7/bin/../jars/datanucleus-api-jdo-3.2.6.jar."
    16/12/26 22:05:41 WARN General: Plugin (Bundle) "org.datanucleus.store.rdbms" is already registered. Ensure you dont have multiple JAR
    versions of the same plugin in the classpath. The URL "file:/C:/spark-2.0.2-bin-hadoop2.7/bin/../jars/datanucleus-rdbms-3.2.9.jar" is
    already registered, and you are trying to register an identical plugin located at URL "file:/C:/spark-2.0.2-bin-
    hadoop2.7/jars/datanucleus-rdbms-3.2.9.jar."
    ```

如果看到上面的输出，就大功告成了！现在你应该可以在 Windows 上运行 Spark 应用程序了。恭喜！👏👏👏

## 修改 hive.exec.scratchdir { #changing-hive.exec.scratchdir }

创建文件 `hive-site.xml`，内容如下：

```xml
<configuration>
  <property>
    <name>hive.exec.scratchdir</name>
    <value>/tmp/mydir</value>
    <description>Scratch space for Hive jobs</description>
  </property>
</configuration>
```

把环境变量 `HADOOP_CONF_DIR` 设置为 `hive-site.xml` 所在的目录，然后启动 Spark 应用程序（例如 `spark-shell`）。

```text
HADOOP_CONF_DIR=conf ./bin/spark-shell
```

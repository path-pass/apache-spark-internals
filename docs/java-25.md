---
title: Java 25
---
# 在 Java 25 上构建和运行 Spark { #build-and-run-spark-on-java-25 }

Apache Spark 4.2.0 的[亮点](https://spark.apache.org/releases/spark-release-4-2-0.html#highlights)之一是 [[SPARK-51167] Build and run Spark on Java 25]({{ spark.jira }}/SPARK-51167)。

## 自己动手构建 { #build-it-yourself }

以下步骤参照 [.github/workflows/build_maven_java25.yml]({{ spark.github }}/.github/workflows/build_maven_java25.yml)。

```console
$ java --version
openjdk 25.0.3 2026-04-21 LTS
OpenJDK Runtime Environment Zulu25.34+17-CA (build 25.0.3+9-LTS)
OpenJDK 64-Bit Server VM Zulu25.34+17-CA (build 25.0.3+9-LTS, mixed mode, sharing)
```

（可选）清空本地构建目录。

```shell
rm -rf ~/.ivy2/local ~/.ivy2/cache
```

检出 [v4.2.0]({{ spark.github }}) 标签。

```shell
gswc v4.2.0 v4.2.0
```

```shell
./build/mvn \
    --no-transfer-progress \
    -DskipTests \
    -Phadoop-cloud,hive,hive-thriftserver,kubernetes,volcano,yarn,jvm-profiler \
    -Djava.version=25 \
    -Dmaven.javadoc.skip=true \
    -Dmaven.scaladoc.skip=true \
    -Dmaven.source.skip \
    -Dcyclonedx.skip=true \
    clean install
```

构建结束时，应该会看到类似的摘要。

```text
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
[INFO] ------------------------------------------------------------------------
[INFO] Total time:  08:49 min
[INFO] Finished at: 2026-07-18T19:26:06+02:00
[INFO] ------------------------------------------------------------------------
```

Java 25 上的 Spark 4.2.0 已经可以正式投入使用了！🥳

```console
$ ./bin/spark-shell --version
WARNING: Using incubator modules: jdk.incubator.vector
WARNING: package sun.security.action not in java.base
Welcome to
      ____              __
     / __/__  ___ _____/ /__
    _\ \/ _ \/ _ `/ __/  '_/
   /___/ .__/\_,_/_/ /_/\_\   version 4.2.0
      /_/

Using Scala version 2.13.18, OpenJDK 64-Bit Server VM, 25.0.3
Branch heads/v4.2.0
Compiled by user jacek on 2026-07-18T17:17:29Z
Revision 32f7299601108917fb01920a54e084595b7b3bf8
Url https://github.com/apache/spark.git
Type --help for more information.
```

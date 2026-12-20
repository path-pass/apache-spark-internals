== 用 Spark SQL 更新 Hive 中以 ORC 文件存储的数据

这个例子来自 Spark 用户邮件列表。

[CAUTION]
====
* FIXME 提供一个完整可用的 Scala 解决方案
* FIXME 把 ORC 文件加载到 dataframe
** `val df = hiveContext.read.format("orc").load(to/path)`
====

解决方案是使用带分区的 ORC 格式 Hive 表：

* Hive 中以 ORC 文件存储的表（使用分区）
* 用 `SQLContext.sql` 向表中插入数据
* 用 `SQLContext.sql` 定期运行 `ALTER TABLE...CONCATENATE`，把大量小文件合并成针对 HDFS 数据块大小优化的大文件
** 由于命令 `CONCATENATE` 就地处理文件，它对任何下游处理都是透明的
* Hive 的方案只是把文件拼接起来
** 它不会修改或改变记录。
** 可以用 ORC 格式更新 Hive 中的数据
** 对 Hive 事务表执行插入、更新、删除操作时，Hive 会定期自动合并文件。目前这只适用于以 ORC 格式存储的表（stored as orc）
** 另一种做法是使用 Hbase，并在其上用 Phoenix 作为 SQL 层
** Hive 最初并不是为更新而设计的，因为它纯粹面向数据仓库；最新版本可以以事务方式执行更新、删除等操作。

前提条件：

* spark-streaming/spark-streaming.md[Spark Streaming] 作业接收大量小事件（平均 10kb）
* 事件存储到 HDFS，例如供 Pig 作业使用
* HDFS 中有大量小文件（数百万个）

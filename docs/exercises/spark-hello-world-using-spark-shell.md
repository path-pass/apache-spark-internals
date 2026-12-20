== 练习：用 Spark shell 和 Scala 编写 Spark 的 Hello World

运行 Spark shell，用 MapReduce 模式统计文件中的单词数。

* 用 `sc.textFile` 把文件读入内存
* 用 `RDD.flatMap` 实现 mapper 步骤
* 用 `reduceByKey` 实现 reducer 步骤

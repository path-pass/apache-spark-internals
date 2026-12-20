== 用 Spark shell 实现 WordCount

大数据入门示例似乎都少不了演示如何分布式统计词频。

在下面的示例中，你将统计 Spark 发行版自带的文件 `README.md` 中各个单词的出现次数，并把结果保存到目录 `README.count` 下。

本示例使用 spark-shell.md[Spark shell]。执行 `spark-shell`。

[source,scala]
----
val lines = sc.textFile("README.md")               // <1>

val words = lines.flatMap(_.split("\\s+"))         // <2>

val wc = words.map(w => (w, 1)).reduceByKey(_ + _) // <3>

wc.saveAsTextFile("README.count")                  // <4>
----
<1> 读取文本文件，参见 spark-io.md[使用输入和输出（I/O）]。
<2> 把每一行拆分成单词，并把结果展平。
<3> 把每个单词映射为一个键值对，并按单词（键）计数。
<4> 把结果保存为文本文件，每个分区一个文件。

执行示例后，查看目录 `README.count` 的内容：

```
$ ls -lt README.count
total 16
-rw-r--r--  1 jacek  staff     0  9 paź 13:36 _SUCCESS
-rw-r--r--  1 jacek  staff  1963  9 paź 13:36 part-00000
-rw-r--r--  1 jacek  staff  1663  9 paź 13:36 part-00001
```

文件 `part-0000x` 包含单词及其计数构成的键值对。

```
$ cat README.count/part-00000
(package,1)
(this,1)
(Version"](http://spark.apache.org/docs/latest/building-spark.html#specifying-the-hadoop-version),1)
(Because,1)
(Python,2)
(cluster.,1)
(its,1)
([run,1)
...
```

=== 进一步（自主）学习

请先阅读问题并给出答案，再查看给出的链接。

1. 为什么目录下有两个文件？
2. 怎样才能只有一个文件？
3. 如何用 `filter` 过滤掉指定的单词？
4. 如何 `count` 单词？

请参阅 spark-rdd-partitions.md[分区]一章，找到部分答案。

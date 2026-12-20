# {{ book.title }}

[Apache Spark](http://spark.apache.org/) 是一个 **开源的分布式通用集群计算框架**，带有（主要是）**内存数据处理引擎**，可以对大规模的静态数据（批处理）或流动数据（流处理）进行 ETL、分析、机器学习和图处理，并为 Scala、Python、Java、R 和 SQL 等编程语言提供了[丰富、简洁的高层 API](#unified-api)。

![Spark 平台](images/spark-platform.png)

你也可以把 Spark 描述为一个分布式数据处理引擎，支持 *批处理和流处理模式*，具备 SQL 查询、图处理和机器学习能力。

与 Hadoop 基于磁盘的两阶段 MapReduce 计算引擎不同，Spark 的多阶段（主要是）内存计算引擎能够在内存中完成大部分计算，因此对于某些应用程序（例如迭代算法或交互式数据挖掘）在大多数情况下性能更好（参见 [Spark officially sets a new record in large-scale sorting](https://databricks.com/blog/2014/11/05/spark-officially-sets-a-new-record-in-large-scale-sorting.html)）。

Spark 的目标是速度、易用性、可扩展性和交互式分析。

Spark 是一个 **用于执行复杂多阶段应用程序的分布式平台**，例如 **机器学习算法** 和 **交互式即席查询**。Spark 为内存集群计算提供了一种高效的抽象，称为[弹性分布式数据集](rdd/index.md)。

借助 Spark 应用框架，Spark 简化了大规模机器学习和预测分析的使用。

Spark 主要用 [Scala](http://scala-lang.org/) 编写，但也为 Java、Python 和 R 等语言提供了开发者 API。

如果你有大量数据需要低延迟处理，而典型的 MapReduce 程序无法满足，Spark 是一个可行的替代方案。

* 跨任意数据源访问任意类型的数据。
* 存储和数据处理的需求巨大。

Apache Spark 项目是一个总称，涵盖构建在 Spark Core 之上的 [SQL](https://jaceklaskowski.gitbooks.io/mastering-spark-sql/)（含 Dataset）、[流处理](https://jaceklaskowski.gitbooks.io/spark-structured-streaming/)、[机器学习](http://spark.apache.org/mllib/)（管道）和 [图](http://spark.apache.org/graphx/) 处理引擎。你可以使用一致的 API 在单个应用程序中运行它们全部。

Spark 既可以在本地运行，也可以在集群中、本地机房或云端运行。它可以运行在 Hadoop YARN、Apache Mesos 之上，也可以以 standalone 方式运行，或运行在云端（Amazon EC2 或 IBM Bluemix）。

Apache Spark 的 [Structured Streaming](https://jaceklaskowski.gitbooks.io/spark-structured-streaming/) 和 [SQL](https://jaceklaskowski.gitbooks.io/mastering-spark-sql/) 编程模型，加上 MLlib 和 GraphX，让开发者和数据科学家更容易构建利用机器学习和图分析的应用程序。

从高层来看，任何 Spark 应用程序都会从某些输入创建 *RDD*，对这些 RDD 执行 rdd:index.md[（惰性）转换]，把它们变成其他形式（形状），最后执行 rdd:index.md[行动] 来收集或存储数据。没多少东西，对吧？

你可以从程序员、数据工程师和管理员的角度来看待 Spark。说实话，这三类人都要在 Spark 上花相当多的时间，才能最终用上所有可用的特性。程序员使用特定语言的 API（在 RDD 层面使用转换和行动），数据工程师使用更高层的抽象，如 DataFrame、Pipeline API 或（连接到 Spark 的）外部工具，而这一切之所以能够运行，最终都是因为管理员搭建好了用于部署 Spark 应用程序的 Spark 集群。

Spark 的目标是成为一个通用计算平台，在单一的统一引擎之上承载各种专门的应用框架。

NOTE: 当你听到 "Apache Spark" 时，它可能指两样东西——Spark 引擎，即 *Spark Core*；或者 Apache Spark 开源项目，这是一个“总称”，涵盖 Spark Core 以及位于其上的配套 Spark 应用框架，即 Spark SQL、spark-streaming/spark-streaming.md[Spark Streaming]、spark-mllib/spark-mllib.md[Spark MLlib] 和 spark-graphx.md[Spark GraphX]，还有 Spark 中主要的数据抽象 rdd:index.md[RDD——弹性分布式数据集]。

## 为什么选择 Spark { #why-spark }

我们先列出选择 Spark 的诸多理由中的几条，之后的概述会从更技术的角度提供帮助。

### 上手容易 { #easy-to-get-started }

Spark 提供了 [spark-shell](tools/spark-shell.md)，让你可以非常轻松地在笔记本电脑的命令行上开始编写和运行 Spark 应用程序。

之后你可以使用 Spark Standalone 内置的集群管理器，把 Spark 应用程序部署到生产级集群上，在完整数据集上运行。

### 面向多样化工作负载的统一引擎 { #unified-engine-for-diverse-workloads }

正如 Apache Spark 的作者 Matei Zaharia 在 [Introduction to AmpLab Spark Internals video](https://youtu.be/49Hr5xZyTEA) 中所说（引用时略有改动）：

> One of the Spark project goals was to deliver a platform that supports a very wide array of *diverse workflows* - not only MapReduce *batch* jobs (there were available in Hadoop already at that time), but also *iterative computations* like graph algorithms or Machine Learning.
>
> And also different scales of workloads from sub-second interactive jobs to jobs that run for many hours.
>
> （Spark 项目的目标之一，是提供一个支持非常广泛的 *多样化工作流* 的平台——不仅是 MapReduce *批处理* 作业（当时 Hadoop 中已经有了），还包括图算法或机器学习这类 *迭代计算*。同时也要支持不同规模的工作负载，从亚秒级的交互式作业到运行好几个小时的作业。）

Spark 用一套丰富而简洁的 API 统一了批处理、交互式和流式工作负载。

Spark 通过 spark-streaming/spark-streaming.md[Spark Streaming] 应用框架支持 *近实时流式工作负载*。

ETL 工作负载和分析工作负载各不相同，但 Spark 尝试为各种工作负载提供一个统一的平台。

图算法和机器学习算法本质上是迭代的，磁盘写入或网络传输越少，性能就越好。

此外还可以通过 Spark shell 支持交互式工作负载。

推荐观看 Cloudera 首席战略官兼联合创始人 Mike Olson 的视频 [What is Apache Spark?](https://youtu.be/SxAxAhn-BDU)，他对 Apache Spark、Spark 在开源社区中的流行，以及 Spark 如何准备取代 MapReduce 成为 Hadoop 中的通用处理引擎，做了非常出色的概述。

=== 汲取分布式批处理的精华

当你想到 *分布式批量数据处理* 时，varia/spark-hadoop.md[Hadoop] 自然会作为一个可行的方案浮现在脑海中。

Spark 从 Hadoop MapReduce 中汲取了许多思想。它们可以很好地协同工作——Spark on YARN 和 HDFS——同时 Spark 提升了分布式计算引擎的性能和简洁性。

对很多人来说，Spark 就是 Hadoop++，即更好的 MapReduce。

这 *并不* 令人意外：没有 Hadoop MapReduce（它的进步与不足），Spark 根本就不会诞生。

=== RDD——分布式并行 Scala 集合

作为 Scala 开发者，你可能会发现 Spark 的 RDD API 与 [Scala 集合 API](http://www.scala-lang.org/docu/files/collections-api/collections.html) 非常相似（甚至完全一样）。

它也提供了 Java、Python 和 R 版本（某种意义上还有 SQL，即 SparkSQL）。

所以，当你在 Scala 中需要分布式集合 API 时，带 RDD API 的 Spark 应该是一个有力的候选。

=== [[rich-standard-library]] 丰富的标准库

在 Spark 中，你不仅能使用 `map` 和 `reduce`（就像 Hadoop MapReduce 作业那样），还能使用大量其他高层算子，让 Spark 查询和应用程序开发更轻松。

它扩展了可用的计算风格，不再局限于 Hadoop MapReduce 中唯一的 map-and-reduce。

=== 人人可用的统一开发与部署环境

无论你使用哪种 Spark 工具——支持多种编程语言的 Spark API（Scala、Java、Python、R），还是 spark-shell.md[Spark shell]，抑或基于 rdd:index.md[RDD] 概念的众多 Spark 应用框架，即 Spark SQL、spark-streaming/spark-streaming.md[Spark Streaming]、spark-mllib/spark-mllib.md[Spark MLlib] 和 spark-graphx.md[Spark GraphX]——你都使用同一套开发和部署环境来处理大数据集并得到结果，无论这个结果是预测（spark-mllib/spark-mllib.md[Spark MLlib]）、结构化数据查询（Spark SQL），还是单纯的大规模分布式批量计算（Spark Core）或流式计算（Spark Streaming）。

Spark 的另一个高效之处在于，团队可以利用成员们已有的不同技能。数据分析师、数据科学家、Python 程序员，或 Java、Scala、R 程序员，都可以通过量身定制的 API 使用同一个 Spark 平台。这让精通不同编程语言的人可以带着各自的专长一起参与 Spark 项目。

=== 交互式探索 / 探索性分析

这也叫做 _即席查询（ad hoc queries）_。

使用 spark-shell.md[Spark shell]，你可以执行计算来处理大量数据（_大数据_）。整个过程是交互式的，在最终投入生产之前探索数据非常有用。

此外，使用 Spark shell，你可以像访问本地机器一样访问任何 spark-cluster.md[Spark 集群]。只需（通过 `--master`）把 Spark shell 指向一个总内存 10TB 的 20 节点集群，就能使用所有组件（及其抽象），如 Spark SQL、Spark MLlib、spark-streaming/spark-streaming.md[Spark Streaming] 和 Spark GraphX。

根据你的需求和技能，你可能会发现 SQL 比编程 API 更合适，或者对图数据结构中的数据（Spark GraphX）应用机器学习算法（Spark MLlib）。

=== 单一环境

无论你擅长哪种编程语言，Scala、Java、Python、R 还是 SQL，都可以使用同一个集群运行时环境来做原型开发、即席查询，以及部署利用 Spark 平台所提供的众多数据接入点的应用程序。

你可以低层到直接使用 RDD API，也可以利用 Spark SQL（Dataset）、Spark MLlib（ML Pipeline）、Spark GraphX（图）或 spark-streaming/spark-streaming.md[Spark Streaming]（DStream）的高层 API。

或者在一个应用程序中把它们全部用上。

针对不同类型工作负载的单一编程模型和执行引擎，简化了开发和部署架构。

=== 支持丰富数据源的数据集成工具包

Spark 可以读取多种类型的数据源——关系型、NoSQL、文件系统等——并支持多种数据格式——Parquet、Avro、CSV、JSON。

无论输入还是输出数据源，都让程序员和数据工程师能够把 Spark 作为平台，以交互方式（使用 Spark shell）或在应用程序中，读取或保存大量数据进行处理。

=== 当年没有的工具，如今触手可及

尽管人们常常建议 [为工作选择合适的工具](http://c2.com/cgi/wiki?PickTheRightToolForTheJob)，但这并不总是可行。时间、个人偏好、你所使用的操作系统，都是决定当下什么才是合适选择的因素（而用锤子也可以是一个合理的选择）。

Spark 在单一的统一开发与运行时环境中融合了许多概念。

* 在 Python 中工具和功能都非常丰富的机器学习（例如 SciKit 库），现在 Scala 开发者也可以使用（作为 Spark MLlib 中的 Pipeline API，或调用 `pipe()`）。
* R 中的 DataFrame 可以在 Scala、Java、Python、R API 中使用。
* 机器学习算法中的单节点计算被迁移成了 Spark MLlib 中的分布式版本。

这个单一平台为 Python、Scala、Java 和 R 程序员，以及数据工程师（SparkR）和科学家（通过 Spark SQL 的 spark-sql-thrift-server.md[Thrift JDBC/ODBC Server] 使用专有的企业数据仓库）提供了大量机会。

也要记住这句谚语：[如果你手里只有锤子，看什么都像钉子](https://en.wiktionary.org/wiki/if_all_you_have_is_a_hammer,_everything_looks_like_a_nail)。

=== 底层优化

Apache Spark 使用 scheduler:DAGScheduler.md[由计算阶段组成的有向无环图（DAG）]（又称 *执行 DAG*）。它会把所有处理推迟到行动真正需要的时候。Spark 的 *惰性求值* 为实施底层优化提供了大量机会（用户因此可以知道得更少、做得更多）。

记住这句谚语：[少即是多](https://en.wiktionary.org/wiki/less_is_more)。

=== 擅长低延迟的迭代工作负载

Spark 支持多样化的工作负载，但成功地瞄准了低延迟的迭代型工作负载。这类工作负载常见于机器学习和图算法。

许多机器学习算法（例如逻辑回归）需要大量迭代，结果模型才能达到最优。图算法在需要遍历所有节点和边时也是如此。当中间的部分结果保存在内存或非常快的固态硬盘中时，这类计算的性能可以得到提升。

Spark 可以 spark-rdd-caching.md[把中间数据缓存在内存中，以加快模型构建和训练]。数据一旦（作为初始步骤）加载到内存，多次复用也不会带来性能下降。

此外，图算法可以在内存中保存部分结果，每次迭代遍历图的一条连接。

当你需要处理大量数据，尤其是大数据时，更少的磁盘访问和网络传输会带来巨大的差别。

=== 让 ETL 更简单

Spark 凭借所支持的多种编程语言——Scala、Java、Python（R 的可能性较小）——让 *抽取、转换和加载（ETL）* 焕然一新。你可以全部使用，也可以为某个问题挑选最合适的那一种。

尤其是 Spark 中的 Scala，能让样板代码大大减少（与其他语言和方法相比，比如用 Java 写 MapReduce）。

<a id="unified-api"></a>

=== [[unified-api]] 统一、简洁的高层 API

Spark 为批量分析（RDD API）、SQL 查询（Dataset API）、实时分析（DStream API）、机器学习（ML Pipeline API）和图处理（Graph API）提供了 *统一、简洁的高层 API*。

开发者不再需要学习许多不同的处理引擎和平台，可以把时间花在针对各个用例掌握框架 API 上（它们都位于单一的计算引擎 Spark 之上）。

=== 使用统一 API 进行不同类型的数据处理

Spark 通过统一的 API 和数据结构，提供 *批处理*、*交互式* 和 *流处理* 三种数据处理方式。

=== 磁盘使用少甚至不用，性能更好

在不久之前，当最流行的分布式计算框架还是 varia/spark-hadoop.md[Hadoop MapReduce] 时，你只有先把数据写到 varia/spark-hadoop.md[Hadoop 分布式文件系统（HDFS）] 这样的外部存储，才能在计算之间（哪怕是部分计算！）复用数据。即使是非常基本的多阶段计算，也可能花费大量时间。它就是受困于 IO（也许还有网络）开销。

构建 Spark 的众多动机之一，就是要有一个擅长数据复用的框架。

Spark 的做法是尽可能多地把数据保存在内存中，并一直保留到作业完成。一个作业包含多少个阶段并不重要，重要的是可用内存，以及你使用 Spark API 的有效程度（从而 rdd:index.md[不发生 shuffle]）。

网络和磁盘 IO 越少，性能越好，而 Spark 会竭力寻找把两者都降到最低的方法。

=== 内置容错

在 Spark 中，故障不被视为特殊情况，而是作为并行和分布式系统的必然结果。Spark 默认就会处理故障并从中恢复，而无需特别复杂的处理逻辑。

=== 小巧的代码库吸引贡献者

Spark 的设计相当简单，与它所提供的功能相比，由此产生的代码量并不大。

Spark 相对小巧的代码库吸引着项目贡献者——以更稳定的节奏扩展平台、修复 bug 的程序员。

== [[i-want-more]] 延伸阅读或观看

* （视频）[Keynote: Spark 2.0 - Matei Zaharia, Apache Spark Creator and CTO of Databricks](https://youtu.be/L029ZNBG7bk)

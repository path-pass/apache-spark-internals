---
title: 首页
icon: material/home
hide:
  - toc
  - navigation
---

# {{ book.title }} 内部原理（Apache Spark {{ spark.version }}） { #the-internals-of-spark-core-apache-spark-420 }

!!! info "关于本中文版"
    本书是 [Jacek Laskowski](https://www.linkedin.com/in/jaceklaskowski) 所著在线书 [The Internals of Spark Core](https://books.japila.pl/apache-spark-internals/) 的中文翻译，原书源码见 [japila-books/apache-spark-internals](https://github.com/japila-books/apache-spark-internals)，依 [Apache License 2.0](https://github.com/path-pass/apache-spark-internals/blob/main/LICENSE) 发布。以下“我”均指原作者。

欢迎阅读在线书 **{{ book.title }} 内部原理**！🤙

我是 [Jacek Laskowski](https://www.linkedin.com/in/jaceklaskowski)，
一名自由职业的 Data(bricks) 工程师 🧱，
专注于
[Apache Spark](https://books.japila.pl/apache-spark-internals/)（包括 [Spark SQL](https://books.japila.pl/spark-sql-internals/) 和 [Spark Structured Streaming](https://books.japila.pl/spark-structured-streaming-internals/)）、
[Delta Lake](https://books.japila.pl/delta-lake-internals/)、
[Unity Catalog](https://books.japila.pl/unity-catalog-internals/)、
[MLflow](https://mlflow.org/ambassadors)、
[DSPy](https://dspy.ai)、
[Databricks](https://github.com/jaceklaskowski/learn-databricks),
也偶尔涉足更广泛的数据、机器学习和 AI 工程领域（主要是在 [Warsaw Data Engineering](https://www.meetup.com/Warsaw-Data-Engineering/) 聚会上）。

很高兴你来到这里，希望你会和我一样享受探索 {{ book.title }} 内部原理的过程。

!!! quote "Flannery O'Connor"
    I write to discover what I know.（我写作，是为了发现我知道什么。）

!!! note ""The Internals Of" 系列"
    我还在写 "The Internals Of" 系列的其他在线书，请访问 ["The Internals Of" 在线书](https://books.japila.pl) 主页。

书中的文字和代码片段来自各种公开来源，出处会随文注明。

现在，让我们深入 [{{ book.title }}](features/index.md) 吧 🔥

---

<small>最后更新：{{ git.date.strftime('%Y-%m-%d') }}</small>

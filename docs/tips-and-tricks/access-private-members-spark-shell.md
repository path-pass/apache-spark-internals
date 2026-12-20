# 在 Spark shell 中访问 Scala 私有成员 { #access-private-members-in-scala-in-spark-shell }

如果想用 Scala 编程语言访问 Spark 中的 `private[spark]` 成员，例如尝试使用 `org.apache.spark.scheduler.DAGScheduler` 等类，就要在 Spark shell 中使用以下技巧：按 [REPL: support for package definition](https://issues.scala-lang.org/browse/SI-5299) 中的说明使用 `:paste -raw`。

打开 `spark-shell` 并执行 `:paste -raw`，之后就可以输入任何合法的 Scala 代码，包括 `package`。

下面的代码片段演示如何访问 `private[spark]` 成员 `DAGScheduler.RESUBMIT_TIMEOUT`：

```text
scala> :paste -raw
// Entering paste mode (ctrl-D to finish)

package org.apache.spark

object spark {
  def test = {
    import org.apache.spark.scheduler._
    println(DAGScheduler.RESUBMIT_TIMEOUT == 200)
  }
}

scala> spark.test
true

scala> sc.version
res0: String = 1.6.0-SNAPSHOT
```

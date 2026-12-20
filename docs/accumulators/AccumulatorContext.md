== [[AccumulatorContext]] AccumulatorContext

`AccumulatorContext` 是 Spark 的一个 `private[spark]` 内部对象，负责通过内部查找表 `originals` 跟踪累加器。Spark 使用 `AccumulatorContext` 对象注册和注销累加器。

查找表 `originals` 把累加器标识符映射到累加器本身。

每个累加器都有自己唯一的累加器 ID，由内部计数器 `nextId` 分配。

=== [[register]] `register` 方法

CAUTION: FIXME

=== [[newId]] `newId` 方法

CAUTION: FIXME

=== [[AccumulatorContext-SQL_ACCUM_IDENTIFIER]] AccumulatorContext.SQL_ACCUM_IDENTIFIER

`AccumulatorContext.SQL_ACCUM_IDENTIFIER` 是 Spark SQL 内部累加器的内部标识符，值为 `sql`，Spark 用它把 spark-sql-SparkPlan.md#SQLMetric[Spark SQL 指标]与其他累加器区分开。

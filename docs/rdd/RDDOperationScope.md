# RDDOperationScope { #rddoperationscope }

## withScope { #withScope }

```scala
withScope[T](
  sc: SparkContext,
  name: String,
  allowNesting: Boolean,
  ignoreParent: Boolean)(
  body: => T): T
withScope[T](
  sc: SparkContext,
  allowNesting: Boolean = false)(
  body: => T): T
```

??? note "参数 name"
    值 | 调用方
    ------|-------
    `checkpoint` | [RDD.doCheckpoint](RDD.md#doCheckpoint)
    *某个* 方法名 | 不带 `name` 执行时
    物理算子的名称（不带后缀 `Exec`）| `SparkPlan.executeQuery`（[Spark SQL]({{ book.spark_sql }}/physical-operators/SparkPlan/#executeQuery)）

`withScope`……FIXME

---

以下情况会使用 `withScope`：

* 调用 `RDD` 的 [doCheckpoint](RDD.md#doCheckpoint) 和 [withScope](RDD.md#withScope) 时（适用于大多数甚至全部 `RDD` API 算子）
* 调用 `SparkContext` 的 [withScope](../SparkContext.md#withScope) 时（适用于大多数甚至全部 `SparkContext` API 算子）
* 调用 `SparkPlan`（[Spark SQL]({{ book.spark_sql }}/physical-operators/SparkPlan/#executeQuery)）的 `executeQuery` 时

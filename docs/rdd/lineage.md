# RDD 血缘关系：逻辑执行计划 { #rdd-lineage-logical-execution-plan }

**RDD 血缘关系**（*RDD 算子图* 或 *RDD 依赖图*）是一个 RDD 的所有父 RDD 构成的图。 

对 RDD 应用转换操作会构建出 RDD 血缘关系，并生成所谓的[逻辑执行计划](#logical-execution-plan)。

!!! note
    **执行有向无环图（DAG）** 或 **物理执行计划** 是[由阶段构成的 DAG](../scheduler/DAGScheduler.md)。

![RDD 血缘关系](../images/rdd-lineage.png)

上面的 RDD 图可以由以下一系列转换操作得到：

```text
val r00 = sc.parallelize(0 to 9)
val r01 = sc.parallelize(0 to 90 by 10)
val r10 = r00.cartesian(r01)
val r11 = r00.map(n => (n, n))
val r12 = r00.zip(r01)
val r13 = r01.keyBy(_ / 20)
val r20 = Seq(r11, r12, r13).foldLeft(r10)(_ union _)
```

因此，RDD 血缘图表示调用行动操作后需要执行哪些转换操作。

## 逻辑执行计划 { #logical-execution-plan }

**逻辑执行计划** 以最早的 RDD（即不依赖其他 RDD 的 RDD，或引用缓存数据的 RDD）为起点，以生成所调用的行动操作结果的 RDD 为终点。

!!! note
    请求 `SparkContext` [运行 Spark 作业](../SparkContext.md#runJob)时，逻辑计划（一个 DAG）会被物化并执行。

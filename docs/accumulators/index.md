# 累加器 { #accumulators }

**累加器** 是一种共享变量，它通过满足结合律和交换律的“加”运算，在 driver 上累积来自各 executor 的值。

主要的抽象是 [AccumulatorV2](AccumulatorV2.md)。

累加器通过 [SparkContext](../SparkContext.md#register) 注册（_创建_），可以带名称，也可以不带。只有带名称的累加器才会显示在 [web UI](../webui/StagePage.md#accumulators) 中。

![Spark UI 中的累加器](../images/webui/spark-webui-accumulators.png)

`DAGScheduler` 负责[更新累加器](../scheduler/DAGScheduler.md#updateAccumulators)，依据的是 executor 在每次心跳时上报的各运行中任务的部分值。

累加器可以序列化，因此，发往 executor 执行的代码可以安全地引用累加器，累加器也可以随代码一起通过网络安全地传输。

```scala
// on the driver
val counter = sc.longAccumulator("counter")

sc.parallelize(1 to 9).foreach { x =>
  // on executors
  counter.add(x) }

// on the driver
println(counter.value)
```

## 延伸阅读 { #further-reading }

* [Performance and Scalability of Broadcast in Spark](https://www.mosharaf.com/wp-content/uploads/mosharaf-spark-bc-report-spring10.pdf)

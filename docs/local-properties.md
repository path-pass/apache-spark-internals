# 本地属性 { #local-properties }

`SparkContext.setLocalProperty` 可以设置键值对，这些键值对会传递给各个任务，任务可以通过 [TaskContext.getLocalProperty](scheduler/TaskContext.md#getLocalProperty) 访问它们。

## 创建逻辑作业组 { #creating-logical-job-groups }

本地属性的用途之一是创建逻辑作业组。无论作业由哪个线程提交，都可以将不同线程启动的作业归入同一个逻辑作业组。

一种常见用法是在某个线程中设置本地属性，使此后在该线程中提交的所有作业归入同一组。例如，设置 spark-scheduler-FairSchedulableBuilder.md[spark.scheduler.pool] 后，FAIR 作业调度器会将这些作业分配到同一个调度池中。

```scala
val data = sc.parallelize(0 to 9)

sc.setLocalProperty("spark.scheduler.pool", "myPool")

// these two jobs (one per action) will run in the myPool pool
data.count
data.collect

sc.setLocalProperty("spark.scheduler.pool", null)

// this job will run in the default pool
data.count
```

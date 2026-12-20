== RDD 缓存与持久化

*缓存*（caching）或 *持久化*（persistence）是针对（迭代式和交互式）Spark 计算的优化技术。它们帮助保存中间的部分结果，以便在后续阶段中复用。因此，这些中间结果以 RDD 的形式保存在内存（默认）或磁盘等更持久的存储介质中，还可以为其创建副本。

可以用操作 <<cache, cache>> *缓存* RDD，也可以用操作 <<persist, persist>> *持久化* RDD。

操作 `cache` 和 `persist` 的区别纯粹是语法上的。`cache` 是 `persist` 或 `persist(MEMORY_ONLY)` 的同义方法，也就是说，`cache` 只是使用默认存储级别 `MEMORY_ONLY` 的 `persist`。

NOTE: 由于 RDD 的缓存与持久化之间只有很小的、纯粹语法上的区别，这两个术语经常互换使用，本文也遵循这一“惯例”。

也可以对 RDD <<unpersist, 取消持久化>>，把 RDD 从内存和 / 或磁盘等持久存储中移除。

=== [[cache]] 缓存 RDD：方法 `cache`

[source, scala]
----
cache(): this.type = persist()
----

`cache` 是使用 storage:StorageLevel.md[存储级别 `MEMORY_ONLY`] 的 <<persist, persist>> 的同义方法。

=== [[persist]] 持久化 RDD：方法 `persist`

[source, scala]
----
persist(): this.type
persist(newLevel: StorageLevel): this.type
----

`persist` 用 storage:StorageLevel.md[存储级别] `newLevel` 把 RDD 标记为需要持久化。

存储级别只能修改一次，否则 `persist` 会报告 `UnsupportedOperationException`：

```
Cannot change storage level of an RDD after it was already assigned a level
```

NOTE: 对于已分配存储级别的 RDD，只有在新存储级别与当前分配的级别相同时，才可以 *假装* 修改它。

首次将 RDD 标记为需要持久化时，Spark 会将其 core:ContextCleaner.md#registerRDDForCleanup[注册到 `ContextCleaner`]（如果可用）和 SparkContext.md#persistRDD[`SparkContext`]。

内部属性 `storageLevel` 会设为传入的存储级别 `newLevel`。

=== [[unpersist]] 取消 RDD 的持久化（清除数据块）：方法 `unpersist`

[source, scala]
----
unpersist(blocking: Boolean = true): this.type
----

被调用时，`unpersist` 会记录如下 INFO 日志：

```
INFO [RddName]: Removing RDD [id] from persistence list
```

然后它调用 SparkContext.md#unpersist[SparkContext.unpersistRDD(id, blocking)]，并把当前存储级别设为 storage:StorageLevel.md[存储级别 `NONE`]。

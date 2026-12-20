== 练习：让阶段失败

本示例展示阶段失败时 Spark 如何重新执行该阶段。

=== 步骤

启动一个 Spark 集群，例如单节点的 Hadoop YARN。

```
start-yarn.sh
```

```
// 2-stage job -- it _appears_ that a stage can be failed only when there is a shuffle
sc.parallelize(0 to 3e3.toInt, 2).map(n => (n % 2, n)).groupByKey.count
```

至少使用 2 个 executor，这样杀死其中一个后，应用程序仍能（在另一个 executor 上）继续运行。

```
YARN_CONF_DIR=hadoop-conf ./bin/spark-shell --master yarn \
  -c spark.shuffle.service.enabled=true \
  --num-executors 2
```

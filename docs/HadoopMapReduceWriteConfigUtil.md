# HadoopMapReduceWriteConfigUtil { #hadoopmapreducewriteconfigutil }

`HadoopMapReduceWriteConfigUtil` 是用于算子 [RDD.saveAsNewAPIHadoopDataset](rdd/PairRDDFunctions.md#saveAsNewAPIHadoopDataset) 的 [HadoopWriteConfigUtil](HadoopWriteConfigUtil.md)。

## 创建实例 { #creating-instance }

创建 `HadoopMapReduceWriteConfigUtil` 需要以下参数：

* <span id="conf"> `SerializableConfiguration`

以下情况会创建 `HadoopMapReduceWriteConfigUtil`：

* 调用 `PairRDDFunctions` 的 [saveAsNewAPIHadoopDataset](rdd/PairRDDFunctions.md#saveAsNewAPIHadoopDataset) 时

## 日志 { #logging }

为 `org.apache.spark.internal.io.HadoopMapReduceWriteConfigUtil` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.HadoopMapReduceWriteConfigUtil.name = org.apache.spark.internal.io.HadoopMapReduceWriteConfigUtil
logger.HadoopMapReduceWriteConfigUtil.level = all
```

参见[日志](spark-logging.md)。

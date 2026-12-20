# HadoopMapRedWriteConfigUtil { #hadoopmapredwriteconfigutil }

`HadoopMapRedWriteConfigUtil` 是用于算子 [RDD.saveAsHadoopDataset](rdd/PairRDDFunctions.md#saveAsHadoopDataset) 的 [HadoopWriteConfigUtil](HadoopWriteConfigUtil.md)。

## 创建实例 { #creating-instance }

创建 `HadoopMapRedWriteConfigUtil` 需要以下参数：

* <span id="conf"> `SerializableJobConf`

以下情况会创建 `HadoopMapRedWriteConfigUtil`：

* 调用 `PairRDDFunctions` 的 [saveAsHadoopDataset](rdd/PairRDDFunctions.md#saveAsHadoopDataset) 时

## 日志 { #logging }

为 `org.apache.spark.internal.io.HadoopMapRedWriteConfigUtil` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.HadoopMapRedWriteConfigUtil.name = org.apache.spark.internal.io.HadoopMapRedWriteConfigUtil
logger.HadoopMapRedWriteConfigUtil.level = all
```

参见[日志](spark-logging.md)。

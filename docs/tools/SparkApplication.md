# SparkApplication { #sparkapplication }

`SparkApplication` 是可[启动](#start)的 Spark 应用程序（即可以用 [spark-submit](spark-submit/index.md) *提交执行* 的应用程序）的[入口点](#implementations)[抽象](#contract)。

## 契约 { #contract }

### <span id="start"> 启动 Spark 应用程序 { #starting-spark-application }

```scala
start(
  args: Array[String], conf: SparkConf): Unit
```

以下情况会使用：

* 请求 `SparkSubmit` [提交应用程序执行](spark-submit/SparkSubmit.md#runMain)时

## 实现 { #implementations }

* `ClientApp`
* [JavaMainApplication](JavaMainApplication.md)
* `KubernetesClientApplication` ([Spark on Kubernetes]({{ book.spark_k8s }}/KubernetesClientApplication))
* `RestSubmissionClientApp`
* `YarnClusterApplication`

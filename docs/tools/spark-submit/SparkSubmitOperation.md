# SparkSubmitOperation { #sparksubmitoperation }

`SparkSubmitOperation` 是 [spark-submit](index.md) [操作](#implementations)的[抽象](#contract)（用于[杀死提交](SparkSubmit.md#kill)或获取[提交状态](SparkSubmit.md#requestStatus)）。

## 契约 { #contract }

### <span id="kill"> 杀死提交 { #killing-submission }

```scala
kill(
  submissionId: String,
  conf: SparkConf): Unit
```

杀死给定的提交

以下情况会使用：

* 请求 `SparkSubmit` [杀死提交](SparkSubmit.md#kill)时

### <span id="printSubmissionStatus"> 显示提交状态 { #displaying-submission-status }

```scala
printSubmissionStatus(
  submissionId: String,
  conf: SparkConf): Unit
```

显示给定提交的状态

以下情况会使用：

* 从 `SparkSubmit` 获取[提交状态](SparkSubmit.md#requestStatus)时

### <span id="supports"> 检查是否支持 Master URL { #checking-whether-master-url-supported }

```scala
supports(
  master: String): Boolean
```

以下情况会使用：

* 请求 `SparkSubmit` [杀死提交](SparkSubmit.md#kill)时，以及从 `SparkSubmit` 获取[提交状态](SparkSubmit.md#requestStatus)时（这两种情况下都通过工具方法 [getSubmitOperations](SparkSubmitUtils.md#getSubmitOperations) 调用 `supports`）

## 实现 { #implementations }

* `K8SSparkSubmitOperation` ([Spark on Kubernetes]({{ book.spark_k8s }}/K8SSparkSubmitOperation))

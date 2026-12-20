# SparkSubmitUtils { #sparksubmitutils }

`SparkSubmitUtils` 为 [SparkSubmit](SparkSubmit.md) 提供工具方法。

## <span id="getSubmitOperations"> getSubmitOperations { #getsubmitoperations }

```scala
getSubmitOperations(
  master: String): SparkSubmitOperation
```

`getSubmitOperations`……FIXME

以下情况会使用 `getSubmitOperations`：

* 请求 `SparkSubmit` [杀死提交](SparkSubmit.md#kill)以及调用它的 [requestStatus](SparkSubmit.md#requestStatus) 时

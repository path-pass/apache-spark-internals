# SparkSubmitUtils { #sparksubmitutils }

!!! note "中文版补充"

    本页中英文原版标为 FIXME 的内容，由中文版根据 Spark 4.2.0 源码补写。

`SparkSubmitUtils` 为 [SparkSubmit](SparkSubmit.md) 提供工具方法。

## <span id="getSubmitOperations"> getSubmitOperations { #getsubmitoperations }

```scala
getSubmitOperations(
  master: String): SparkSubmitOperation
```

`getSubmitOperations` 通过 Java 的 `ServiceLoader` 加载所有 [SparkSubmitOperation](SparkSubmitOperation.md)，并返回支持给定 master URL 的那一个。

如果找到多个，会抛出 `SparkException`：

```text
Multiple([x]) external SparkSubmitOperations clients registered for master url [master].
```

如果一个都没有，会抛出 `IllegalArgumentException`：

```text
No external SparkSubmitOperations clients found for master url: '[master]'
```

以下情况会使用 `getSubmitOperations`：

* 请求 `SparkSubmit` [杀死提交](SparkSubmit.md#kill)以及调用它的 [requestStatus](SparkSubmit.md#requestStatus) 时

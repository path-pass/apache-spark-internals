# SparkUITab { #sparkuitab }

`SparkUITab` 是 [WebUITab](WebUITab.md) 抽象的扩展，表示带有[应用程序名称](#appName)和 [Spark 版本](#appSparkVersion)的 [UI 标签页](#implementations)。

## 实现 { #implementations }

* [EnvironmentTab](EnvironmentTab.md)
* [ExecutorsTab](ExecutorsTab.md)
* [JobsTab](JobsTab.md)
* [StagesTab](StagesTab.md)
* [StorageTab](StorageTab.md)

## 创建实例 { #creating-instance }

创建 `SparkUITab` 需要以下参数：

* <span id="parent"> 父 [SparkUI](SparkUI.md)
* <span id="prefix"> URL 前缀

??? note "抽象类"
    `SparkUITab` 是一个抽象类，不能直接创建。创建[具体的 SparkUITab 实现](#implementations)时，会间接创建它。

## <span id="appName"> 应用程序名称 { #application-name }

```scala
appName: String
```

`appName` 从[父 SparkUI](#parent) 获取 [appName](SparkUI.md#appName)。

## <span id="appSparkVersion"> Spark 版本 { #spark-version }

```scala
appSparkVersion: String
```

`appSparkVersion` 从[父 SparkUI](#parent) 获取 [appSparkVersion](SparkUI.md#appSparkVersion)。

# EnvironmentPage { #environmentpage }

## 待审校 { #review-me }

<span id="prefix"></span>
`EnvironmentPage` 是一种 [WebUIPage](WebUIPage.md)，其[前缀](WebUIPage.md#prefix)为空。

只有在[创建](EnvironmentTab.md#creating-instance) `EnvironmentTab` 时，才会[创建](#creating-instance) `EnvironmentPage`。

## 创建 EnvironmentPage 实例 { #creating-instance }

创建 `EnvironmentPage` 需要以下参数：

* <span id="parent"></span> 父 [EnvironmentTab](EnvironmentTab.md)
* <span id="conf"></span> [SparkConf](../SparkConf.md)
* <span id="store"></span> [AppStatusStore](../status/AppStatusStore.md)

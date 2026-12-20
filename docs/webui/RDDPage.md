# RDDPage { #RDDPage }

<span id="prefix"></span>
`RDDPage` 是一种 [WebUIPage](WebUIPage.md)，其[前缀](WebUIPage.md#prefix)为 *rdd*。

只有在[创建](StorageTab.md#creating-instance) `StorageTab` 时，才会[创建](#creating-instance) `RDDPage`。

<span id="creating-instance"></span>
创建 `RDDPage` 需要以下参数：

* <span id="parent"></span> 父 [SparkUITab](SparkUITab.md)
* <span id="store"></span> [AppStatusStore](../status/AppStatusStore.md)

## 方法 `render` { #render }

```scala
render(request: HttpServletRequest): Seq[Node]
```

!!! note

    `render` 是 [WebUIPage 契约](WebUIPage.md#render)的一部分，用于……FIXME。

`render`……FIXME

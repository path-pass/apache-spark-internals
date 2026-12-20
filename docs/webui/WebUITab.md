# WebUITab { #webuitab }

`WebUITab` 是 [UI 标签页](#implementations)的抽象，标签页有[名称](#name)和[页面](#pages)。

## 实现 { #implementations }

* [SparkUITab](SparkUITab.md)

## 创建实例 { #creating-instance }

创建 `WebUITab` 需要以下参数：

* <span id="parent"> [WebUI](WebUI.md)
* <span id="prefix"> 前缀

??? note "抽象类"
    `WebUITab` 是一个抽象类，不能直接创建。创建[具体的 WebUITab 实现](#implementations)时，会间接创建它。

## <span id="name"> 名称 { #name }

```scala
name: String
```

`WebUITab` 有一个名称，默认是首字母大写的[前缀](#prefix)。

## <span id="pages"> 页面 { #pages }

```scala
pages: ArrayBuffer[WebUIPage]
```

`WebUITab` 包含若干 [WebUIPage](WebUIPage.md)。

## <span id="attachPage"> 挂载页面 { #attaching-page }

```scala
attachPage(
  page: WebUIPage): Unit
```

`attachPage`（在注册表 [pages](#pages) 中）注册该 [WebUIPage](WebUIPage.md)。

`attachPage` 把这个 `WebUITab` 的[前缀](#prefix)加在给定 [WebUIPage](WebUIPage.md) 的[前缀](WebUIPage.md#prefix)之前：

```text
[prefix]/[page.prefix]
```

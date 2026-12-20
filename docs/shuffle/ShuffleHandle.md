---
tags:
  - DeveloperApi
---

# ShuffleHandle { #shufflehandle }

`ShuffleHandle` 是对 [shuffle 句柄](#implementations)的抽象，[ShuffleManager](ShuffleManager.md) 借助它把有关 shuffle 的信息传给任务。

`ShuffleHandle` 实现了 `Serializable` 接口（[Java]({{ java.api }}/java/io/Serializable)）。

## 实现 { #implementations }

* [BaseShuffleHandle](BaseShuffleHandle.md)

## 创建实例 { #creating-instance }

创建 `ShuffleHandle` 需要以下参数：

* <span id="shuffleId"> Shuffle ID

??? note "抽象类"
    `ShuffleHandle` 是一个抽象类，不能直接创建。创建[具体的 ShuffleHandle 实现](#implementations)时，会间接创建它。

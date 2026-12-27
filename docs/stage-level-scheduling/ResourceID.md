---
tags:
  - DeveloperApi
---

# ResourceID { #resourceid }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`ResourceID` 是资源的标识，由[组件名](#componentName)和[资源名](#resourceName)组成。

## 创建实例 { #creating-instance }

创建 `ResourceID` 需要以下参数：

* <span id="componentName"> 组件名（例如 `spark.driver`、`spark.executor` 或 `spark.task`）
* <span id="resourceName"> 资源名（例如 `gpu`）

以下情况会创建 `ResourceID`：

* 使用 [ResourceUtils](ResourceUtils.md) 列出 [SparkConf](../SparkConf.md) 中配置的资源时（`listResourceIds`）
* 使用 [ResourceUtils](ResourceUtils.md) 为 [ResourceProfile](ResourceProfile.md) 分配或发现资源时
* Spark Standalone 准备资源文件时（`StandaloneResourceUtils`）
* Spark on YARN 转换或检查 GPU 和 FPGA 的资源配置时（`ResourceRequestHelper`）

## 配置属性的名称 { #confPrefix }

`ResourceID` 决定了资源相关配置属性的名称：

方法 | 配置属性
-----|---------
<span id="amountConf"> `amountConf` | `[componentName].resource.[resourceName].amount`
<span id="discoveryScriptConf"> `discoveryScriptConf` | `[componentName].resource.[resourceName].discoveryScript`
<span id="vendorConf"> `vendorConf` | `[componentName].resource.[resourceName].vendor`

例如，`new ResourceID("spark.executor", "gpu")` 对应的数量配置属性是 `spark.executor.resource.gpu.amount`。

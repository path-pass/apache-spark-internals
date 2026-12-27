# MetricsConfig { #metricsconfig }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`MetricsConfig` 是 [MetricsSystem](MetricsSystem.md) 的配置（即指标[源](Source.md)和 [sink](Sink.md)）。

创建 [MetricsSystem](MetricsSystem.md#creating-instance) 时，会[创建](#creating-instance) `MetricsConfig`。

`MetricsConfig` 使用 *metrics.properties* 作为默认的指标配置文件，通过配置属性 [spark.metrics.conf](configuration-properties.md#spark.metrics.conf) 配置。加载该文件时，Spark 优先使用指定路径，其次使用 Spark 的 CLASSPATH。

`MetricsConfig` 接受以 ``spark.metrics.conf.`` 为前缀的配置属性所给出的指标配置。

Spark 自带文件 `conf/metrics.properties.template`，它是指标配置的模板。

`MetricsConfig` [确保](#setDefaultProperties)[默认指标属性](#default-properties)始终有定义。

<span id="default-properties"></span>

**MetricsConfig 的默认指标属性**

| 名称 | 说明 |
|---|---|
| `*.sink.servlet.class` | `org.apache.spark.metrics.sink.MetricsServlet` |
| `*.sink.servlet.path` | `/metrics/json` |
| `master.sink.servlet.path` | `/metrics/master/json` |
| `applications.sink.servlet.path` | `/metrics/applications/json` |

!!! note

    指标配置设置的优先级顺序如下：

    1. [默认指标属性](#default-properties)
    1. 配置属性 [spark.metrics.conf](configuration-properties.md#spark.metrics.conf) 或配置文件 `metrics.properties`
    1. 以 ``spark.metrics.conf.`` 为前缀的 Spark 属性

<span id="creating-instance"></span>

<span id="conf"></span>
创建 `MetricsConfig` 时需要一个 [SparkConf](../SparkConf.md)。

<span id="internal-registries"></span>

**MetricsConfig 的内部注册表和计数器**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="properties"></span> `properties`

</td>
<td markdown="block">

保存指标属性的 [java.util.Properties](https://docs.oracle.com/javase/8/docs/api/java/util/Properties.html)

用于[初始化](#initialize)各子系统的 [perInstanceSubProperties](#perInstanceSubProperties)。

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="perInstanceSubProperties"></span> `perInstanceSubProperties`

</td>
<td markdown="block">

按子系统划分的指标属性查找表

</td>
</tr>
</table>

## 初始化 MetricsConfig：`initialize` 方法 { #initialize }

```scala
initialize(): Unit
```

`initialize` [设置默认属性](#setDefaultProperties)，并[从配置文件加载配置属性](#loadPropertiesFromFile)（配置文件由配置属性 [spark.metrics.conf](configuration-properties.md#spark.metrics.conf) 指定）。

`initialize` 从 [SparkConf](#conf) 取出所有以 *spark.metrics.conf.* 为前缀的 Spark 属性，去掉前缀后添加到 [properties](#properties) 中。

最后，`initialize` [按 Spark 子系统拆分配置](#perInstanceSubProperties)，然后把默认配置（记为 `*`）分配给所有子系统。

!!! note

    `initialize` 接受 `*`（星号）表示默认配置，Spark 子系统名称则可以是任意大小写字母的组合。

!!! note

    仅在[创建](MetricsSystem.md#creating-instance) `MetricsSystem` 时使用 `initialize`。

## 内部方法 `setDefaultProperties` { #setDefaultProperties }

```scala
setDefaultProperties(prop: Properties): Unit
```

`setDefaultProperties`（在输入的 `prop` 中）设置[默认属性](#default-properties)。

!!! note

    仅在 `MetricsConfig` [初始化](#initialize)时使用 `setDefaultProperties`。

## 加载自定义指标配置文件或 metrics.properties：`loadPropertiesFromFile` 方法 { #loadPropertiesFromFile }

```scala
loadPropertiesFromFile(path: Option[String]): Unit
```

`loadPropertiesFromFile` 尝试打开输入的 `path` 文件（如已定义），或者（CLASSPATH 上的）默认指标配置文件 *metrics.properties*。

只要其中一个文件可用，`loadPropertiesFromFile` 就把属性加载到注册表 [properties](#properties) 中。

出现异常时，日志中会出现如下 ERROR 消息，后面跟着异常信息。

```
ERROR Error loading configuration file [file]
```

!!! note

    仅在 `MetricsConfig` [初始化](#initialize)时使用 `loadPropertiesFromFile`。

## 按子系统分组属性：`subProperties` 方法 { #subProperties }

```scala
subProperties(prop: Properties, regex: Regex): mutable.HashMap[String, Properties]
```

`subProperties` 接收属性集 `prop`，并按给定的 `regex` 拆解其中的键。`subProperties` 取出（键按 `regex` 匹配到的）前缀作为新键，匹配到的后缀作为值。

```scala
driver.hello.world => (driver, (hello.world))
```

!!! note

    `MetricsConfig` [初始化](#initialize)（以应用默认指标配置）时，以及 `MetricsSystem` [注册指标源](MetricsSystem.md#registerSources)和 [sink](MetricsSystem.md#registerSinks) 时，会使用 `subProperties`。

## `getInstance` 方法 { #getInstance }

```scala
getInstance(inst: String): Properties
```

`getInstance`……FIXME

!!! note

    以下情况会使用 `getInstance`：

    * 调用 `MetricsSystem` 的 [registerSources](MetricsSystem.md#registerSources) 时
    * 调用 `MetricsSystem` 的 [registerSinks](MetricsSystem.md#registerSinks) 时

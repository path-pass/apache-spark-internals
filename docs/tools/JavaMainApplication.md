# JavaMainApplication { #javamainapplication }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`JavaMainApplication` 是一种 [SparkApplication](SparkApplication.md)，它包装一个带有静态 `main` 方法的普通类。

## 创建实例 { #creating-instance }

创建 `JavaMainApplication` 需要以下参数：

* <span id="klass"> 主类

[SparkSubmit](spark-submit/SparkSubmit.md) 运行主类时，如果主类不是 [SparkApplication](SparkApplication.md)，就会创建 `JavaMainApplication`。

## 启动应用程序 { #start }

```scala
start(
  args: Array[String],
  conf: SparkConf): Unit
```

`start` 是 [SparkApplication](SparkApplication.md#start) 抽象的一部分。

`start` 查找[主类](#klass)的 `main` 方法，把 [SparkConf](../SparkConf.md) 中的所有配置设置为 JVM 系统属性，然后以给定的参数调用 `main` 方法。

如果 `main` 方法不是静态的，会抛出 `IllegalStateException`：

```text
The main method in the given main class must be static
```

!!! note

    由于配置通过系统属性传递，在同一个 JVM 中运行多个 `JavaMainApplication`，可能因配置互相泄漏而产生不确定的行为。

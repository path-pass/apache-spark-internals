# ExternalClusterManager { #externalclustermanager }

`ExternalClusterManager` 是[可插拔集群管理器](#implementations)的[抽象](#contract)。创建 [SparkContext](../SparkContext.md) 时，这些集群管理器可以为给定的 [master URL](#canCreate) 创建 [SchedulerBackend](#createSchedulerBackend) 和 [TaskScheduler](#createTaskScheduler)。

!!! note
    对可插拔集群管理器的支持是在 [SPARK-13904 Add support for pluggable cluster manager](https://issues.apache.org/jira/browse/SPARK-13904) 中引入的。

`ExternalClusterManager` 可以[通过 `java.util.ServiceLoader` 机制注册](../SparkContext-creating-instance-internals.md#getClusterManager)，服务标记文件放在 `META-INF/services` 目录下。

## 契约 { #contract }

### <span id="canCreate"> 检查是否支持 Master URL { #checking-support-for-master-url }

```scala
canCreate(
  masterURL: String): Boolean
```

检查该集群管理器实例能否为给定的 master URL 创建调度组件

创建 [SparkContext](../SparkContext.md) 并从中获取[集群管理器](../SparkContext.md#getClusterManager)时使用

### <span id="createSchedulerBackend"> 创建 SchedulerBackend { #creating-schedulerbackend }

```scala
createSchedulerBackend(
  sc: SparkContext,
  masterURL: String,
  scheduler: TaskScheduler): SchedulerBackend
```

为给定的 [SparkContext](../SparkContext.md)、master URL 和 [TaskScheduler](TaskScheduler.md) 创建 [SchedulerBackend](SchedulerBackend.md)。

创建 [SparkContext](../SparkContext.md) 并从中获取 [SchedulerBackend 和 TaskScheduler](../SparkContext.md#createTaskScheduler) 时使用

### <span id="createTaskScheduler"> 创建 TaskScheduler { #creating-taskscheduler }

```scala
createTaskScheduler(
  sc: SparkContext,
  masterURL: String): TaskScheduler
```

为给定的 [SparkContext](../SparkContext.md) 和 master URL 创建 [TaskScheduler](TaskScheduler.md)

创建 [SparkContext](../SparkContext.md) 并从中获取 [SchedulerBackend 和 TaskScheduler](../SparkContext.md#createTaskScheduler) 时使用

### <span id="initialize"> 初始化调度组件 { #initializing-scheduling-components }

```scala
initialize(
  scheduler: TaskScheduler,
  backend: SchedulerBackend): Unit
```

初始化 [TaskScheduler](TaskScheduler.md) 和 [SchedulerBackend](SchedulerBackend.md)

创建 [SparkContext](../SparkContext.md) 并从中获取 [SchedulerBackend 和 TaskScheduler](../SparkContext.md#createTaskScheduler) 时使用

## 实现 { #implementations }

* `KubernetesClusterManager` ([Spark on Kubernetes]({{ book.spark_k8s }}/KubernetesClusterManager))
* `MesosClusterManager`
* `YarnClusterManager`

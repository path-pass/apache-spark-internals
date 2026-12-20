# Spark 架构

Spark 采用 *master/worker 架构*。由一个 [driver](driver.md) 与单一的协调者 [master](master.md) 通信，master 管理着 [workers](workers.md)，而 [executors](executor/Executor.md) 运行在 worker 中。

**Spark 架构**

![](images/driver-sparkcontext-clustermanager-workers-executors.png)

driver 和 executor 各自运行在独立的 Java 进程中。你可以把它们全部运行在同一台机器上（_水平集群_）、分别运行在不同机器上（_垂直集群_），或采用混合的机器配置。

**Spark 架构细节**

![](images/sparkapp-sparkcontext-master-slaves.png)

物理机器称为 *主机（hosts）* 或 *节点（nodes）*。

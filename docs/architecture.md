= Spark 架构

Spark 采用 *master/worker 架构*。由一个 spark-driver.md[driver] 与单一的协调者 spark-master.md[master] 通信，master 管理着 spark-workers.md[workers]，而 executor:Executor.md[executors] 运行在 worker 中。

.Spark 架构
image::driver-sparkcontext-clustermanager-workers-executors.png[align="center"]

driver 和 executor 各自运行在独立的 Java 进程中。你可以把它们全部运行在同一台机器上（_水平集群_）、分别运行在不同机器上（_垂直集群_），或采用混合的机器配置。

.Spark 架构细节
image::sparkapp-sparkcontext-master-slaves.png[align="center"]

物理机器称为 *主机（hosts）* 或 *节点（nodes）*。

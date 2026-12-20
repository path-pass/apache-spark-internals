== Spark Standalone：用 ZooKeeper 实现 Master 高可用

TIP: 阅读 ../spark-standalone-Master.md#recovery-mode[恢复模式]，了解相关原理。

你将启动两个 standalone Master。

你需要 4 个终端（根据需要调整地址）：

启动 ZooKeeper。

创建配置文件 `ha.conf`，内容如下：

```
spark.deploy.recoveryMode=ZOOKEEPER
spark.deploy.zookeeper.url=<zookeeper_host>:2181
spark.deploy.zookeeper.dir=/spark
```

启动第一个 standalone Master。

```
./sbin/start-master.sh -h localhost -p 7077 --webui-port 8080 --properties-file ha.conf
```

启动第二个 standalone Master。

NOTE: 无法用 `./sbin/start-master.sh` 在同一台机器上再启动一个 standalone Master 实例，因为该脚本假定每台机器只有一个实例。我们将修改脚本，使之成为可能。

```
$ cp ./sbin/start-master{,-2}.sh

$ grep "CLASS 1" ./sbin/start-master-2.sh
"$\{SPARK_HOME}/sbin"/spark-daemon.sh start $CLASS 1 \

$ sed -i -e 's/CLASS 1/CLASS 2/' sbin/start-master-2.sh

$ grep "CLASS 1" ./sbin/start-master-2.sh

$ grep "CLASS 2" ./sbin/start-master-2.sh
"$\{SPARK_HOME}/sbin"/spark-daemon.sh start $CLASS 2 \

$ ./sbin/start-master-2.sh -h localhost -p 17077 --webui-port 18080 --properties-file ha.conf
```

可以像下面这样用命令 `jps` 查看当前运行的实例数：

```
$ jps -lm
5024 sun.tools.jps.Jps -lm
4994 org.apache.spark.deploy.master.Master --ip japila.local --port 7077 --webui-port 8080 -h localhost -p 17077 --webui-port 18080 --properties-file ha.conf
4808 org.apache.spark.deploy.master.Master --ip japila.local --port 7077 --webui-port 8080 -h localhost -p 7077 --webui-port 8080 --properties-file ha.conf
4778 org.apache.zookeeper.server.quorum.QuorumPeerMain config/zookeeper.properties
```

启动一个 standalone Worker。

```
./sbin/start-slave.sh spark://localhost:7077,localhost:17077
```

启动 Spark shell。

```
./bin/spark-shell --master spark://localhost:7077,localhost:17077
```

等待 Spark shell 连接到活跃的 standalone Master。

找出哪个 standalone Master 处于活跃状态（只能有一个），杀死它。观察另一个 standalone Master 如何接管，并让 Spark shell 向该 Master 注册。查看该 master 的 UI。

还可以杀死 worker，并通过活跃 master 的日志确认该 worker 已立即退出。

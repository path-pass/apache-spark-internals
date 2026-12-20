== 使用从 JDBC 数据源读取的 Dataset（以 PostgreSQL 为例）

带上所用数据库的 JDBC 驱动启动 `spark-shell`。本例中是 PostgreSQL JDBC 驱动。

NOTE: 直接从 [Maven 仓库](http://central.maven.org/maven2/org/postgresql/postgresql/42.1.1/postgresql-42.1.1.jar) 下载 PostgreSQL JDBC 驱动 42.1.1 的 jar。

[TIP]
====
执行以下命令，让 `spark-shell` 自己把 jar 下载到目录 `~/.ivy2/jars`：

```
./bin/spark-shell --packages org.postgresql:postgresql:42.1.1
```

驱动文件的完整路径类似于 `/Users/jacek/.ivy2/jars/org.postgresql_postgresql-42.1.1.jar`。

`spark-shell` 下载驱动时会出现以下输出。

```
Ivy Default Cache set to: /Users/jacek/.ivy2/cache
The jars for the packages stored in: /Users/jacek/.ivy2/jars
:: loading settings :: url = jar:file:/Users/jacek/dev/oss/spark/assembly/target/scala-2.11/jars/ivy-2.4.0.jar!/org/apache/ivy/core/settings/ivysettings.xml
org.postgresql#postgresql added as a dependency
:: resolving dependencies :: org.apache.spark#spark-submit-parent;1.0
	confs: [default]
	found org.postgresql#postgresql;42.1.1 in central
downloading https://repo1.maven.org/maven2/org/postgresql/postgresql/42.1.1/postgresql-42.1.1.jar ...
	[SUCCESSFUL ] org.postgresql#postgresql;42.1.1!postgresql.jar(bundle) (205ms)
:: resolution report :: resolve 1887ms :: artifacts dl 207ms
	:: modules in use:
	org.postgresql#postgresql;42.1.1 from central in [default]
	---------------------------------------------------------------------
	|                  |            modules            ||   artifacts   |
	|       conf       | number| search|dwnlded|evicted|| number|dwnlded|
	---------------------------------------------------------------------
	|      default     |   1   |   1   |   1   |   0   ||   1   |   1   |
	---------------------------------------------------------------------
:: retrieving :: org.apache.spark#spark-submit-parent
	confs: [default]
	1 artifacts copied, 0 already retrieved (695kB/8ms)
```
====

启动 `./bin/spark-shell` 时，用命令行选项 spark-submit/index.md#driver-class-path[--driver-class-path] 指定驱动 jar 的路径。

```
SPARK_PRINT_LAUNCH_COMMAND=1 ./bin/spark-shell --driver-class-path /Users/jacek/.ivy2/jars/org.postgresql_postgresql-42.1.1.jar
```

这样就为用 JDBC 驱动访问 PostgreSQL 做好了配置。

执行以下代码，访问 `sparkdb` 中的表 `projects`。

[source, scala]
----
// that gives an one-partition Dataset
val opts = Map(
  "url" -> "jdbc:postgresql:sparkdb",
  "dbtable" -> "projects")
val df = spark.
  read.
  format("jdbc").
  options(opts).
  load
----

NOTE: 如有需要，可以用选项 `user` 和 `password` 指定凭据。

[source, scala]
----
// Note the number of partition (aka numPartitions)
scala> df.explain
== Physical Plan ==
*Scan JDBCRelation(projects) [numPartitions=1] [id#0,name#1,website#2] ReadSchema: struct<id:int,name:string,website:string>

scala> df.show(truncate = false)
+---+------------+-----------------------+
|id |name        |website                |
+---+------------+-----------------------+
|1  |Apache Spark|http://spark.apache.org|
|2  |Apache Hive |http://hive.apache.org |
|3  |Apache Kafka|http://kafka.apache.org|
|4  |Apache Flink|http://flink.apache.org|
+---+------------+-----------------------+

// use jdbc method with predicates to define partitions
import java.util.Properties
val df4parts = spark.
  read.
  jdbc(
    url = "jdbc:postgresql:sparkdb",
    table = "projects",
    predicates = Array("id=1", "id=2", "id=3", "id=4"),
    connectionProperties = new Properties())

// Note the number of partitions (aka numPartitions)
scala> df4parts.explain
== Physical Plan ==
*Scan JDBCRelation(projects) [numPartitions=4] [id#16,name#17,website#18] ReadSchema: struct<id:int,name:string,website:string>

scala> df4parts.show(truncate = false)
+---+------------+-----------------------+
|id |name        |website                |
+---+------------+-----------------------+
|1  |Apache Spark|http://spark.apache.org|
|2  |Apache Hive |http://hive.apache.org |
|3  |Apache Kafka|http://kafka.apache.org|
|4  |Apache Flink|http://flink.apache.org|
+---+------------+-----------------------+
----

=== 故障排除

可能出错的事，迟早会出错。下面列出可能遇到的问题及其解决办法。

==== java.sql.SQLException: No suitable driver

确保 JDBC 驱动位于 CLASSPATH 中。按上文所述使用 spark-submit/index.md#driver-class-path[--driver-class-path]（`--packages` 或 `--jars` 都不行）。

```
scala> val df = spark.
     |   read.
     |   format("jdbc").
     |   options(opts).
     |   load
java.sql.SQLException: No suitable driver
  at java.sql.DriverManager.getDriver(DriverManager.java:315)
  at org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions$$anonfun$7.apply(JDBCOptions.scala:84)
  at org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions$$anonfun$7.apply(JDBCOptions.scala:84)
  at scala.Option.getOrElse(Option.scala:121)
  at org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions.<init>(JDBCOptions.scala:83)
  at org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions.<init>(JDBCOptions.scala:34)
  at org.apache.spark.sql.execution.datasources.jdbc.JdbcRelationProvider.createRelation(JdbcRelationProvider.scala:32)
  at org.apache.spark.sql.execution.datasources.DataSource.resolveRelation(DataSource.scala:301)
  at org.apache.spark.sql.DataFrameReader.load(DataFrameReader.scala:190)
  at org.apache.spark.sql.DataFrameReader.load(DataFrameReader.scala:158)
  ... 52 elided
```

=== 配置 PostgreSQL

NOTE: 我用的是 Mac OS X，所以你的情况可能不同（YMMV，即 *Your Mileage May Vary*）。

按以下各节配置好 PostgreSQL 数据库。

* <<installation, 安装>>
* <<starting-database-server, 启动数据库服务器>>
* <<creating-database, 创建数据库>>
* <<accessing-database, 访问数据库>>
* <<creating-table, 创建表>>
* <<dropping-database, 删除数据库>>
* <<stopping-database-server, 停止数据库服务器>>

==== [[installation]] 安装

按相关说明安装 PostgreSQL（TK，出处待补）。

CAUTION: 本页是作者自用的速查表，这样就不必在网上搜索安装步骤了。

```
$ initdb /usr/local/var/postgres -E utf8
The files belonging to this database system will be owned by user "jacek".
This user must also own the server process.

The database cluster will be initialized with locale "pl_pl.utf-8".
initdb: could not find suitable text search configuration for locale "pl_pl.utf-8"
The default text search configuration will be set to "simple".

Data page checksums are disabled.

creating directory /usr/local/var/postgres ... ok
creating subdirectories ... ok
selecting default max_connections ... 100
selecting default shared_buffers ... 128MB
selecting dynamic shared memory implementation ... posix
creating configuration files ... ok
creating template1 database in /usr/local/var/postgres/base/1 ... ok
initializing pg_authid ... ok
initializing dependencies ... ok
creating system views ... ok
loading system objects' descriptions ... ok
creating collations ... ok
creating conversions ... ok
creating dictionaries ... ok
setting privileges on built-in objects ... ok
creating information schema ... ok
loading PL/pgSQL server-side language ... ok
vacuuming database template1 ... ok
copying template1 to template0 ... ok
copying template1 to postgres ... ok
syncing data to disk ... ok

WARNING: enabling "trust" authentication for local connections
You can change this by editing pg_hba.conf or using the option -A, or
--auth-local and --auth-host, the next time you run initdb.

Success. You can now start the database server using:

    pg_ctl -D /usr/local/var/postgres -l logfile start
```

==== [[starting-database-server]] 启动数据库服务器

NOTE: 参阅官方文档中的 [17.3. Starting the Database Server](http://www.postgresql.org/docs/current/static/server-start.html)。

[TIP]
====
在 PostgreSQL 中将语句日志记录选项设为 `all`，以便在日志中查看查询语句。

```
log_statement = 'all'
```

在用 `brew` 安装了 PostgreSQL 的 Mac OS X 上，把 `log_statement = 'all'` 添加到 `/usr/local/var/postgres/postgresql.conf`。 { #add-log_statement-all-to-usrlocalvarpostgrespostgresqlconf-on-mac-os-x-with-postgresql-installed-using-brew }
====

用 `pg_ctl` 启动数据库服务器。

```
$ pg_ctl -D /usr/local/var/postgres -l logfile start
server starting
```

也可以用 `postgres` 运行数据库服务器。

```
$ postgres -D /usr/local/var/postgres
```

==== [[creating-database]] 创建数据库

```
$ createdb sparkdb
```

TIP: 参阅官方文档中的 [createdb](http://www.postgresql.org/docs/current/static/app-createdb.html)。

==== 访问数据库

用 `psql sparkdb` 访问数据库。

```
$ psql sparkdb
psql (9.6.2)
Type "help" for help.

sparkdb=#
```

执行 `SELECT version()`，查看所连接的数据库服务器的版本。

```
sparkdb=# SELECT version();
                                                   version
--------------------------------------------------------------------------------------------------------------
 PostgreSQL 9.6.2 on x86_64-apple-darwin14.5.0, compiled by Apple LLVM version 7.0.2 (clang-700.1.81), 64-bit
(1 row)
```

用 `\h` 获取帮助，用 `\q` 退出会话。

==== 创建表

用命令 `CREATE TABLE` 创建表。

```
CREATE TABLE projects (
  id SERIAL PRIMARY KEY,
  name text,
  website text
);
```

插入几行数据，初始化该表。

```
INSERT INTO projects (name, website) VALUES ('Apache Spark', 'http://spark.apache.org');
INSERT INTO projects (name, website) VALUES ('Apache Hive', 'http://hive.apache.org');
INSERT INTO projects VALUES (DEFAULT, 'Apache Kafka', 'http://kafka.apache.org');
INSERT INTO projects VALUES (DEFAULT, 'Apache Flink', 'http://flink.apache.org');
```

执行 `select * from projects;`，确认表 `projects` 中有以下记录：

```
sparkdb=# select * from projects;
 id |     name     |         website
----+--------------+-------------------------
  1 | Apache Spark | http://spark.apache.org
  2 | Apache Hive  | http://hive.apache.org
  3 | Apache Kafka | http://kafka.apache.org
  4 | Apache Flink | http://flink.apache.org
(4 rows)
```

==== 删除数据库

```
$ dropdb sparkdb
```

TIP: 参阅官方文档中的 [dropdb](http://www.postgresql.org/docs/current/static/app-dropdb.html)。

==== 停止数据库服务器

```
pg_ctl -D /usr/local/var/postgres stop
```

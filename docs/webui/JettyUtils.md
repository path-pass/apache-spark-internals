== [[JettyUtils]] JettyUtils

`JettyUtils` 是一组<<utility-methods, 工具方法>>，用于创建 Jetty HTTP 服务器专用的组件。

[[utility-methods]]
.JettyUtils 的工具方法
[cols="1,2",options="header",width="100%"]
|===
| 名称
| 描述

| <<createServlet, createServlet>>
| 创建一个 HttpServlet

| <<createStaticHandler, createStaticHandler>>
| 创建一个用于静态内容的 Handler

| <<createServletHandler, createServletHandler>>
| 为某个路径创建一个 ServletContextHandler

| <<createRedirectHandler, createRedirectHandler>>
|
|===

=== [[createServletHandler]] 为路径创建 ServletContextHandler：方法 `createServletHandler`

[source, scala]
----
createServletHandler(
  path: String,
  servlet: HttpServlet,
  basePath: String): ServletContextHandler
createServletHandler[T <: AnyRef](
  path: String,
  servletParams: ServletParams[T],
  securityMgr: SecurityManager,
  conf: SparkConf,
  basePath: String = ""): ServletContextHandler // <1>
----
<1> 调用上面第一个 `createServletHandler` 重载方法，该方法接受三个参数。

`createServletHandler`……FIXME

[NOTE]
====
以下情况会使用 `createServletHandler`：

* 调用 `WebUI` 的 spark-webui-WebUI.md#attachPage[attachPage] 时

* 调用 `MetricsServlet` 的 `getHandlers` 时

* 调用 Spark Standalone 的 `WorkerWebUI` 的 `initialize` 时 { #spark-standalones-workerwebui-is-requested-to-initialize }
====

=== [[createServlet]] 创建 HttpServlet：方法 `createServlet`

[source, scala]
----
createServlet[T <: AnyRef](
  servletParams: ServletParams[T],
  securityMgr: SecurityManager,
  conf: SparkConf): HttpServlet
----

`createServlet` 创建响应头 `X-Frame-Options`。如果定义了配置属性 spark-webui-properties.md#spark.ui.allowFramingFrom[spark.ui.allowFramingFrom]，则响应头的值为 `ALLOW-FROM` 后接该属性的值，否则为 `SAMEORIGIN`。

`createServlet` 创建一个支持 `GET` 请求的 Java Servlet `HttpServlet`。

处理 `GET` 请求时，该 `HttpServlet` 首先调用 `SecurityManager` 的 `checkUIViewPermissions`，检查远程用户是否有查看权限。

[TIP]
====
为 `org.apache.spark.SecurityManager` logger 启用 `DEBUG` 日志级别，即可查看 `SecurityManager` 执行安全检查时的情况。

在 `conf/log4j.properties` 中添加以下内容：

```
log4j.logger.org.apache.spark.SecurityManager=DEBUG
```

日志中会出现如下 DEBUG 消息：

```
DEBUG SecurityManager: user=[user] aclsEnabled=[aclsEnabled] viewAcls=[viewAcls] viewAclsGroups=[viewAclsGroups]
```
====

查看权限检查通过后，该 `HttpServlet` 发送包含以下内容的响应：

* FIXME

如果远程用户无权查看该页面，该 `HttpServlet` 会发送包含以下内容的错误响应：

* 状态码 `403`

* 值为“no-cache, no-store, must-revalidate”的响应头 `Cache-Control`

* 错误消息：“User is not authorized to access this page.”

NOTE: 只有调用 `JettyUtils` 的 <<createServletHandler, createServletHandler>> 时，才会使用 `createServlet`。

=== [[createStaticHandler]] 创建用于静态内容的 Handler：方法 `createStaticHandler`

[source, scala]
----
createStaticHandler(resourceBase: String, path: String): ServletContextHandler
----

`createStaticHandler` 创建一个处理器，用于提供静态目录中的文件

在内部，`createStaticHandler` 创建一个 Jetty `ServletContextHandler`，并把初始化参数 `org.eclipse.jetty.servlet.Default.gzip` 设为 `false`。

`createRedirectHandler` 创建一个 Jetty [DefaultServlet](https://www.eclipse.org/jetty/javadoc/current/org/eclipse/jetty/servlet/DefaultServlet.html)。

[NOTE]
====
引用 Jetty 官方文档中关于 [DefaultServlet](https://www.eclipse.org/jetty/javadoc/current/org/eclipse/jetty/servlet/DefaultServlet.html) 的说明：

> *DefaultServlet* The default servlet. This servlet, normally mapped to `/`, provides the handling for static content, OPTION and TRACE methods for the context. The following initParameters are supported, these can be set either on the servlet itself or as ServletContext initParameters with a prefix of `org.eclipse.jetty.servlet.Default.`

（DefaultServlet：默认 servlet。该 servlet 通常映射到 `/`，负责处理该上下文中的静态内容以及 OPTION 和 TRACE 请求。支持以下 initParameters，它们既可以在 servlet 本身上设置，也可以作为带前缀 `org.eclipse.jetty.servlet.Default.` 的 ServletContext initParameters 设置。）

因此，`org.eclipse.jetty.servlet.Default.gzip` 用于为 Jetty 的 `DefaultServlet` 配置初始化参数 [gzip](https://www.eclipse.org/jetty/documentation/current/advanced-extras.html#default-servlet-init)。

> *gzip* If set to true, then static content will be served as gzip content encoded if a matching resource is found ending with ".gz" (default `false`) (deprecated: use precompressed)

（gzip：如果设为 true，且找到以“.gz”结尾的匹配资源，静态内容会以 gzip 内容编码提供（默认值 `false`）（已弃用：请使用 precompressed）。）

====

`createRedirectHandler` 在 Spark 类加载器中解析 `resourceBase`，如果成功，就把 Jetty `DefaultServlet` 的初始化参数 `resourceBase` 设为该 URL。

NOTE: 初始化参数 [resourceBase](https://www.eclipse.org/jetty/documentation/current/advanced-extras.html#default-servlet-init) 用于替换上下文的资源根目录。

`createRedirectHandler` 请求 `ServletContextHandler` 将 `path` 设为上下文路径，并注册 `DefaultServlet` 来处理该路径下的请求。

如果无法解析输入的 `resourceBase`，`createRedirectHandler` 会抛出 `Exception`。

```
Could not find resource path for Web UI: [resourceBase]
```

NOTE: 请求 spark-webui-SparkUI.md#initialize[SparkUI]、spark-history-server:HistoryServer.md#initialize[HistoryServer]、Spark Standalone 的 `MasterWebUI` 和 `WorkerWebUI`、Spark on Mesos 的 `MesosClusterUI` 初始化时，会使用 `createStaticHandler`。

=== [[createRedirectHandler]] 方法 `createRedirectHandler`

[source, scala]
----
createRedirectHandler(
  srcPath: String,
  destPath: String,
  beforeRedirect: HttpServletRequest => Unit = x => (),
  basePath: String = "",
  httpMethods: Set[String] = Set("GET")): ServletContextHandler
----

`createRedirectHandler`……FIXME

NOTE: 请求 spark-webui-SparkUI.md#initialize[SparkUI] 和 Spark Standalone 的 `MasterWebUI` 初始化时，会使用 `createRedirectHandler`。

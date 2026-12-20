== [[UIRootFromServletContext]] UIRootFromServletContext

`UIRootFromServletContext` 在 Jetty `ContextHandler` 中管理当前的 <<attribute, UIRoot>> 对象。

[[attribute]]
`UIRootFromServletContext` 用自身的规范名称作为上下文属性名，用于（在 Jetty 的 `ContextHandler` 中）<<setUiRoot, 设置>>或<<getUiRoot, 获取>>当前的 spark-api-UIRoot.md[UIRoot] 对象。

NOTE: [ContextHandler](https://www.eclipse.org/jetty/javadoc/current/org/eclipse/jetty/server/handler/ContextHandler.html) 是多个 Jetty `Handlers` 共享的环境，例如 URI 上下文路径、类加载器、静态资源根目录。

本质上，`UIRootFromServletContext` 只是连接两个世界的“桥梁”：Spark 的 spark-api-UIRoot.md[UIRoot] 和 Jetty 的 `ContextHandler`。

=== [[setUiRoot]] `setUiRoot` 方法

[source, scala]
----
setUiRoot(contextHandler: ContextHandler, uiRoot: UIRoot): Unit
----

`setUiRoot`……FIXME

NOTE: 仅在请求 `ApiRootResource` spark-api-ApiRootResource.md#getServletHandler[注册上下文处理器 /api/*] 时使用 `setUiRoot`。

=== [[getUiRoot]] `getUiRoot` 方法

[source, scala]
----
getUiRoot(context: ServletContext): UIRoot
----

`getUiRoot`……FIXME

NOTE: 仅在从 `ApiRequestContext` 获取当前 spark-api-ApiRequestContext.md#uiRoot[UIRoot] 时使用 `getUiRoot`。

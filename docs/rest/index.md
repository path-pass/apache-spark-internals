= 状态 REST API：使用 REST API 监控 Spark 应用程序

*状态 REST API* 是 spark-api-UIRoot.md[应用程序 UI 信息的根容器]中 URI 路径 `/api/v1` 下的一组 REST 端点：

* [[SparkUI]] spark-webui-SparkUI.md[SparkUI]：为处于活动状态的 Spark 应用程序（即仍在运行的 Spark 应用程序）提供应用程序 UI

* [[HistoryServer]] spark-history-server:HistoryServer.md[HistoryServer]：为处于活动状态或已完成的 Spark 应用程序（即仍在运行或已经结束的 Spark 应用程序）提供应用程序 UI

状态 REST API 使用主资源类 spark-api-ApiRootResource.md[ApiRootResource]，由它注册 URI <<paths, 路径 `/api/v1` 及其子路径>>。

[[paths]]
.URI 路径
[cols="1,2",options="header",width="100%"]
|===
| 路径
| 说明

| [[applications]] `applications`
| [[ApplicationListResource]] 委托给资源类 spark-api-ApplicationListResource.md[ApplicationListResource]

| [[applications_appId]] `applications/\{appId}`
| [[OneApplicationResource]] 委托给资源类 spark-api-OneApplicationResource.md[OneApplicationResource]

| [[version]] `version`
| 用当前 Spark 版本创建一个 `VersionInfo`
|===

状态 REST API 使用以下组件：

* [Jersey RESTful Web Services 框架](https://jersey.github.io/)，支持 [Java API for RESTful Web Services](https://github.com/jax-rs)（JAX-RS API）

* [Eclipse Jetty](https://www.eclipse.org/jetty/)，用作轻量级 HTTP 服务器和 [Java Servlet](https://jcp.org/en/jsr/detail?id=369) 容器

# UIRootFromServletContext { #UIRootFromServletContext }

`UIRootFromServletContext` 在 Jetty `ContextHandler` 中管理当前的 [UIRoot](#attribute) 对象。

<span id="attribute"></span>
`UIRootFromServletContext` 用自身的规范名称作为上下文属性名，用于（在 Jetty 的 `ContextHandler` 中）[设置](#setUiRoot)或[获取](#getUiRoot)当前的 [UIRoot](UIRoot.md) 对象。

!!! note

    [ContextHandler](https://www.eclipse.org/jetty/javadoc/current/org/eclipse/jetty/server/handler/ContextHandler.html) 是多个 Jetty `Handlers` 共享的环境，例如 URI 上下文路径、类加载器、静态资源根目录。

本质上，`UIRootFromServletContext` 只是连接两个世界的“桥梁”：Spark 的 [UIRoot](UIRoot.md) 和 Jetty 的 `ContextHandler`。

## `setUiRoot` 方法 { #setUiRoot }

```scala
setUiRoot(contextHandler: ContextHandler, uiRoot: UIRoot): Unit
```

`setUiRoot`……FIXME

!!! note

    仅在请求 `ApiRootResource` [注册上下文处理器 /api/*](ApiRootResource.md#getServletHandler) 时使用 `setUiRoot`。

## `getUiRoot` 方法 { #getUiRoot }

```scala
getUiRoot(context: ServletContext): UIRoot
```

`getUiRoot`……FIXME

!!! note

    仅在从 `ApiRequestContext` 获取当前 [UIRoot](ApiRequestContext.md#uiRoot) 时使用 `getUiRoot`。

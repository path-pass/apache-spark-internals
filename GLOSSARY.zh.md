# 中文翻译约定与术语表

本仓库是 [japila-books/apache-spark-internals](https://github.com/japila-books/apache-spark-internals)（作者 Jacek Laskowski,Apache License 2.0）的中文翻译。

## 翻译规则

1. **忠实原文**:只翻译，不改原文含义，也不在正文里修正原文的技术错误或断链（这类问题单独记录，另行决定是否加译注）。
2. **不动的内容**:代码块（含其中的日志输出）、行内代码（包括英文复数写法，如 `SparkContexts`）、类名 / 方法名 / 配置属性名、链接目标（URL 和 `xxx.md#anchor`）、图片路径、`{{ ... }}` / `{% ... %}` / `{# ... #}` 宏、`<span id="...">`、front matter 的 `tags`/`hide`/`icon`。
3. **pymdownx 语法原样保留**:`!!! 类型 "标题"`、`??? 类型 "标题"`、`???+`、标签页 `=== "Scala"`、代码注解 `(1)!` 及其编号列表、代码围栏属性。只翻译其中可见的标题和说明文字。注意区分标签页 `=== "标题"`（有引号）和原文残留的 AsciiDoc 标题 `=== 标题`。
4. **标题锚点**:所有级别（H1–H6）的标题，翻译后都在末尾补上原文实际生成的锚点，例如 `## Creating Instance` → `## 创建实例 { #creating-instance }`。以原文渲染后的真实 id 为准：同名标题的第二个是 `creating-instance_1`，含宏的标题按宏展开后的文字计算。标题里已有 `{ #xxx }` 的保持原样。
5. **原文残留的 AsciiDoc 语法**（`=== 标题`、`image::`、`xxx.md[文字]`、`<<id, 文字>>`、`NOTE:`、`|===` 表格等）保持原样，只翻译其中的自然语言文字。唯一例外：`[文字](https://url)` 改写成 `[文字](https://url)`，因为这种写法在 MkDocs 里本来就渲染成坏链接，文字换成中文后整段都会被吞进 URL。
6. **术语**:代码标识符和指向具体类的链接文字保留英文；普通概念用下表的中文译名（例如作为概念的 stage 译“阶段”，作为类的 `Stage` 保留）。英文括注只在每页第一次正式定义时加一次，之后只用中文。
7. **标点和强调**：
    - 中文正文用全角标点；代码、URL、语法标记和引用的英文原文除外。
    - 半角 `(` 紧跟在 `]` 后面会被解析成 Markdown 链接，所以中文括注一律用全角括号。
    - `**粗体**`、`*斜体*` 与相邻汉字之间要留空格，否则在 `pymdownx.betterem` 下不生效、会直接显示星号。
    - 翻译完运行 `python -I tools/zh_fix.py <文件...>` 统一处理以上三点，不带参数运行则执行自检。
8. **句式**:避免连续被动句。常见模板：
    - `X is used when Y` → “Y 时会使用 / 调用 X”
    - `X is requested to foo` → “调用 X 的 foo”
    - `X is requested for Y` → “从 X 获取 Y”
    - `X takes the following to be created` → “创建 X 需要以下参数”
    - `X is created when:` + 列表 → “以下情况会创建 X:” + 列表（保留列表结构）;`X is used when:` → “以下情况会使用 X:”
    - `X prints out the following INFO message to the logs` → “X 会记录如下 INFO 日志”
    - `Enable ALL logging level for X logger to see what happens inside` → "为 X logger 启用 `ALL` 日志级别，即可查看其内部运行情况"
    - `Add the following line to conf/log4j2.properties` → "在 `conf/log4j2.properties` 中添加以下内容"（原文常写单数 line，实际可能是多行）
    - `returns whether ... (true) or not (false)` → “如果……，则返回 `true`，否则返回 `false`”
    - 链接文字是方法名时保留方法名：`is requested to [run](Task.md#run)` → "调用 `Task` 的 [run](Task.md#run) 时"
9. **引用的英文原文**（论文、scaladoc、访谈）保留英文，后面附上中文翻译。作为链接文字的 JIRA 工单标题、文章 / 演讲标题保留英文，不加翻译。

## 验收

每批译文都要和原文（`git show HEAD:<路径>`）逐页对比，并和英文原版的构建结果对比：

- `mkdocs build` 的 WARNING 数量和坏链接 / 坏锚点列表不能比英文原版多；
- 每页渲染后的 HTML id 集合不能少，也不能出现重复；
- 代码块内容逐字一致；
- Markdown 链接和图片的目标集合一致（`URL[文字]` 改写多出来的除外）;
- `<strong>` / `<em>` 数量一致，渲染出来的页面里不能有多余的字面星号。

原文本身已有的缺陷（例如未定义的 `{{ spark.api }}`、指向不存在锚点的链接）单独记录，不计入回归。

## 术语表

| English | 中文 |
|---|---|
| abstraction / abstract class / trait | 抽象 / 抽象类 / 特质 |
| accumulator | 累加器 |
| action | 行动操作（上下文明确时简称“行动”）|
| application | 应用程序 |
| barrier epoch / epoch（同步计数）| 屏障轮次 / 轮次 |
| attempt(task / stage attempt) | 尝试（任务尝试 / 阶段尝试）|
| block / shuffle block | 数据块 / shuffle 数据块 |
| broadcast variable | 广播变量 |
| cache / persist | 缓存 / 持久化 |
| checkpoint | 检查点 |
| closure | 闭包 |
| cluster manager | 集群管理器 |
| collection / element / record | 集合 / 元素 / 记录 |
| configuration property | 配置属性 |
| Contract（章节标题）| 契约 |
| Barrier Coordinator（描述性名称）| 屏障协调器（类名 `BarrierCoordinator` 保留）|
| core services | 核心服务 |
| Creating Instance | 创建实例 |
| DAG | 有向无环图（DAG）|
| default value | 默认值 |
| Demo | 演示 |
| deploy mode | 部署模式 |
| driver / executor / worker / master / block manager（作为普通概念）| 保留英文 |
| event / listener / listener bus | 事件 / 监听器 / 监听器总线 |
| execution memory / storage memory | 执行内存 / 存储内存 |
| factory method | 工厂方法 |
| fault tolerance / fault-tolerant | 容错性 / 容错的 |
| fetch | 拉取 |
| flag | 标志 |
| Implementations（章节标题）| 实现 |
| internal properties | 内部属性 |
| internal registry | 内部字段 / 内部注册表（看具体数据结构）|
| pipeline（ML / 数据管道）| 管道（区别于 pipelining 流水线化）|
| job | 作业 |
| lazy evaluation | 惰性求值 |
| lineage / lineage graph | 血缘关系 / 血缘图 |
| Location-Stickiness | 位置偏好 |
| logging / logger | 日志 / logger |
| map output | map 输出 |
| message | 消息 |
| metric | 指标 |
| narrow / wide dependency | 窄依赖 / 宽依赖 |
| narrow transformation | 窄转换 |
| on-heap / off-heap | 堆内 / 堆外 |
| parallelism | 并行度 |
| partition / partitioner | 分区 / 分区器 |
| pipelining | 流水线化 |
| preferred locations / data locality | 首选位置 / 数据本地性 |
| Resources（文末章节）| 参考资料 |
| response "bundle" | 响应集合 |
| retry | 重试 |
| Review Me | 待审校 |
| RPC endpoint | RPC 端点 |
| scheduler / scheduler backend | 调度器 / 调度后端 |
| serializer / deserialization | 序列化器 / 反序列化 |
| shuffle / shuffle dependency | shuffle（不译）/ shuffle 依赖 |
| signature | 签名 |
| speculative execution | 推测执行 |
| fluent API | 支持链式调用的 API（不用“流式 API”，避免与流处理混淆）|
| Spark History Server | Spark 历史服务器（与导航一致）|
| resource profile / ResourceProfile | 资源配置（类名 `ResourceProfile` 保留）；不译“配置文件” |
| spill | 溢写 |
| stage | 阶段 |
| storage level | 存储级别 |
| task / task set | 任务 / 任务集（`Task 0` 这类编号写成“任务 0”）|
| thread pool | 线程池 |
| transformation | 转换操作（上下文明确时简称“转换”）|
| kill (executor / task) | 杀死（不用“终止”，以免和 terminate / stop 混淆）|
| decommission | 下线 |
| Dynamic Allocation of Executors | Executor 动态分配（导航里的 Dynamic Resource Allocation 译“动态资源分配”）|
| resource offer / revive offers | 资源 offer（不译）/ 重新发起资源 offer |
| management queue（LiveListenerBus）| 管理队列 |
| shuffle handle | shuffle 句柄 |
| shuffle reader / writer | shuffle 读取器 / 写入器 |
| sorter | 排序器 |
| (block) resolver | （数据块）解析器 |
| spillable collection | 可溢写集合 |
| map output / map task | map 输出 / map 任务（map、reduce 不译）|
| 功能名（External Shuffle Service、Push-Based Shuffle 等）| 与导航一致：外部 Shuffle 服务、基于推送的 Shuffle；大小写跟原文走，原文小写的普通说法用小写 shuffle |

"""中文译文的机械修正(只动正文,不碰代码块/行内代码/链接目标/宏)。

1. 紧挨汉字的半角 , : ; ? ! ( ) 改为全角
2. **粗体** / *斜体* 与相邻汉字之间补空格(pymdownx.betterem smart 模式下否则不生效)
3. AsciiDoc 的 URL[文字] 改为 Markdown 的 [文字](URL)

用法: python -I tools/zh_fix.py docs/a.md docs/b.md ...
"""
import re
import sys

CJK = r"一-鿿"
# 受保护片段:行内代码、Markdown 链接/图片目标、{{ 宏 }}、{ #id } 属性、<html 标签>、裸 URL
PROTECT = re.compile(
    r"`+[^`]*`+"
    r"|\]\([^)]*\)"
    r"|\{\{.*?\}\}|\{%.*?%\}"
    r"|\{\s*[#.][^}]*\}"
    r"|<[^>\n]+>"
    r"|https?://[^\s\[\]()<>]+"
)


def fix_prose(text: str) -> str:
    parts, last = [], 0
    for m in PROTECT.finditer(text):
        parts.append(("t", text[last:m.start()]))
        parts.append(("p", m.group(0)))
        last = m.end()
    parts.append(("t", text[last:]))
    out, pos = [], 0
    for i, (kind, s) in enumerate(parts):
        if kind == "t":
            # 中文行里,后面不跟空白/数字的半角逗号,以及紧跟强调结束符的半角冒号,都是中文标点
            def zh_line(m, base=pos):
                a = text.rfind("\n", 0, base + m.start()) + 1
                b = text.find("\n", base + m.start())
                return bool(re.search(rf"[{CJK}]", text[a:b if b >= 0 else len(text)]))
            s = re.sub(r",(?![ \t\d])", lambda m: "\uff0c" if zh_line(m) else m.group(0), s)
            s = re.sub(r"(?<=[*_]):(?![\s/])", lambda m: "\uff1a" if zh_line(m) else m.group(0), s)
            s = re.sub(rf"(?<=[{CJK}]),|,(?=[{CJK}])", "\uff0c", s)
            s = re.sub(rf"(?<=[{CJK}]);", "\uff1b", s)
            s = re.sub(rf"(?<=[{CJK}])\?", "\uff1f", s)
            s = re.sub(rf"(?<=[{CJK}])!(?!\[)", "\uff01", s)
            s = re.sub(rf"(?<=[{CJK}\uff09]):(?!//)", "\uff1a", s)
            s = re.sub(rf";(?=[{CJK}])", "\uff1b", s)
            s = re.sub(rf":(?=[{CJK}\u2026])", "\uff1a", s)  # `x`:中文 / RDD:如果 / `x`:……
            s = re.sub(r"(?<=[\uff09\u3001-\u303f]),", "\uff0c", s)
            s = re.sub(r"(?<=[\uff09\u3001-\u303f]):", "\uff1a", s)
        pos += len(parts[i][1])
        out.append(s)
    return fix_quotes("".join(out))


def fix_quotes(text: str) -> str:
    # 每行里受保护片段之外的半角双引号按顺序两两配对,内容含汉字的那一对改成中文引号
    lines = text.split("\n")
    for n, line in enumerate(lines):
        prot = [False] * len(line)
        for m in PROTECT.finditer(line):
            for k in range(m.start(), m.end()):
                prot[k] = True
        qs = [i for i, c in enumerate(line) if c == '"' and not prot[i]]
        chars = list(line)
        for o, c in zip(qs[0::2], qs[1::2]):
            if re.search(rf"[{CJK}]", line[o + 1:c]):
                chars[o], chars[c] = "\u201c", "\u201d"
        lines[n] = "".join(chars)
    return "\n".join(lines)


def fix_emphasis(line: str) -> str:
    """**粗体** / *斜体*:按出现顺序两两配对,去掉内侧空格,外侧紧邻汉字时补空格。

    行首的列表标记(`* ` / `** `)和行内代码不参与配对。
    """
    code = [False] * len(line)
    for m in re.finditer(r"`+[^`]*`+", line):
        for k in range(m.start(), m.end()):
            code[k] = True
    lead = re.match(r"^\s*\*+\s", line)
    start = lead.end() if lead else 0
    runs = {1: [], 2: []}
    for m in re.finditer(r"\*+", line):
        # 两侧都是空白的星号(如乘号 a * b)不是强调分隔符
        lone = (m.start() == 0 or line[m.start() - 1].isspace()) and (m.end() == len(line) or line[m.end()].isspace())
        if m.start() >= start and not code[m.start()] and not lone and len(m.group(0)) in runs:
            runs[len(m.group(0))].append(m.start())
    edits = []  # (open_pos, close_pos, width)
    for w, pos in runs.items():
        for o, c in zip(pos[0::2], pos[1::2]):
            edits.append((o, c, w))
    for o, c, w in sorted(edits, reverse=True):
        inner = line[o + w:c].strip()
        if not inner:
            continue
        pre, post = line[:o], line[c + w:]
        if re.search(rf"[{CJK}]$", pre):
            pre += " "
        if re.match(rf"[{CJK}]", post):
            post = " " + post
        line = pre + "*" * w + inner + "*" * w + post
    return line


def fix_parens(line: str) -> str:
    # 整行做括号配对:跳过行内代码;紧跟 ] 的是 Markdown 链接目标,也跳过
    code = [False] * len(line)
    for m in re.finditer(r"`+[^`]*`+", line):
        for k in range(m.start(), m.end()):
            code[k] = True
    # 纯英文的链接文字（如 JIRA 标题原文）照原样保留,不改括号
    for m in re.finditer(r"\[([^\[\]]*)\]\(", line):
        if not re.search(rf"[{CJK}]", m.group(1)):
            for k in range(m.start(), m.end() - 1):
                code[k] = True
    chars, stack = list(line), []
    has_cjk = bool(re.search(rf"[{CJK}]", re.sub(r"`+[^`]*`+", "", line)))
    is_cjk = lambda c: bool(re.match(rf"[{CJK}\u3000-\u303f\uff01-\uff60]", c))
    for k, c in enumerate(line):
        if code[k]:
            continue
        if c == "(":
            stack.append(k)
        elif c == ")" and stack:
            i = stack.pop()
            if i > 0 and line[i - 1] == "]":
                continue
            inner = line[i + 1:k]
            near = (i > 0 and is_cjk(line[i - 1])) or (k + 1 < len(line) and is_cjk(line[k + 1]))
            call = i > 0 and re.match(r"[A-Za-z0-9_]", line[i - 1])
            if near or re.search(rf"[{CJK}]", re.sub(r"\]\([^)]*\)|`[^`]*`", "", inner)) or (
                    has_cjk and inner.strip() and not call):
                chars[i], chars[k] = "\uff08", "\uff09"
    out = "".join(chars)
    if not has_cjk:
        return out
    out = re.sub(r" ?\uff09 ?(?=[^\s*_`\[{])", "\uff09", out)
    # 行首缩进及列表 / 引用标记后面的空格不能删
    return re.sub(r"(?:(^\s*(?:(?:[*+>-]|\d+\.|#{1,6}) )?|\]\] )| ?)\uff08 ?", lambda m: (m.group(1) or "") + "\uff08", out)


def fix_url_brackets(line: str) -> str:
    # https://x[文字] → [文字](https://x);原文这种 AsciiDoc 写法在 MkDocs 下本来就是坏链接
    # ++url++[文字] 是 AsciiDoc 直通写法,++ 只是定界符
    # 文字里可含转义的 \],未转义的 [ 要转义,否则 Markdown 链接文字括号不配对
    return re.sub(r"(?<![(\[<])(\+\+)?(https?://[^\s\[\]()<>]+?)(?(1)\+\+)\[((?:\\.|[^\]\n\\])+)\]",
                  lambda m: "[" + re.sub(r"(?<!\\)\[", r"\\[", m.group(3)) + "](" + m.group(2) + ")", line)


def process(src: str) -> str:
    out, fence, comment = [], None, False
    for line in src.splitlines(keepends=True):
        # 多行 HTML 注释不渲染,原样保留英文
        if comment or ("<!--" in line and "-->" not in line.split("<!--", 1)[1]):
            comment = "-->" not in line if comment else True
            out.append(line)
            continue
        m = re.match(r"^\s*(```+|~~~+)", line)
        if m:
            tok = m.group(1)
            if fence is None:
                fence = tok
            elif tok.startswith(fence[0]) and len(tok) >= len(fence):
                fence = None
            out.append(line)
            continue
        if fence is not None:
            out.append(line)
            continue
        line = fix_url_brackets(line)
        line = fix_emphasis(line)
        if re.match(r"^\s*(!!!|\?\?\?|===)", line):
            out.append(line)  # 提示框 / 标签页标题行:引号是语法,不动
            continue
        line = fix_parens(line)
        line = fix_prose(line)
        if re.search(rf"[{CJK}]", line):
            line = re.sub(r"(?<=[^\s:]):[ \t]*$", "\uff1a", line)  # 中文行行尾冒号
        out.append(line)
    return "".join(out)


def selfcheck():
    assert process("是一个**框架**,带有") == "是一个 **框架**，带有"
    assert process("由 [SPARK-1 Foo (Bar)](u) 引入") == "由 [SPARK-1 Foo (Bar)](u) 引入"
    assert process("驱动(driver)和 `a,b` 以及 [x](y.md#a,b)") == "驱动（driver）和 `a,b` 以及 [x](y.md#a,b)"
    assert process("见 https://a.b/c_d[少即是多]。") == "见 [少即是多](https://a.b/c_d)。"
    assert process("使用 ++https://a.b/x#c-d-++[S.load] 方法") == "使用 [S.load](https://a.b/x#c-d-) 方法"
    assert process("```\n中文,代码\n```\n") == "```\n中文,代码\n```\n"
    assert process("<!---\nsee https://a.b[x],中文\n-->\n中文,好") == "<!---\nsee https://a.b[x],中文\n-->\n中文，好"
    assert process("见 https://a.b/c[[SPARK-1\\] 标题]。") == "见 [\\[SPARK-1\\] 标题](https://a.b/c)。"
    assert process("[运行 X](并为 Y)") == "[运行 X](并为 Y)"  # 已是链接语法的不动,交给 linkdiff 检查
    assert process("{{ book.title }},内部") == "{{ book.title }}，内部"
    assert process("例如**甲**和**乙**\u3002") == "例如 **甲** 和 **乙**\u3002"
    assert process("对象(分布在[分区](a.md)上)之上") == "对象\uff08分布在[分区](a.md)上\uff09之上"
    assert process("如下所示(`sc` 是实例):") == "如下所示\uff08`sc` 是实例\uff09\uff1a"
    assert process("[分区](a.md)数组") == "[分区](a.md)数组"
    assert process("是一个 **框架 **,带有（主要是）** 引擎**,可以") == "是一个 **框架**\uff0c带有\uff08主要是\uff09**引擎**\uff0c可以"
    assert process("提供 *批处理 *、* 交互式* 和 *流*") == "提供 *批处理*\u3001*交互式* 和 *流*"
    assert process("** driver 一旦终止") == "** driver 一旦终止"
    assert process("是一个 `Serializable`([Java](u.html))(因此)") == "是一个 `Serializable`\uff08[Java](u.html)\uff09\uff08因此\uff09"
    assert process("会报告 `IllegalArgumentException`:\n") == "会报告 `IllegalArgumentException`\uff1a\n"
    assert process("调用 `RDD.collect()(0)` 和 foo(x) 中") == "调用 `RDD.collect()(0)` 和 foo(x) 中"
    assert process("称为 **\"屏障调度\"**,它") == "称为 **\u201c屏障调度\u201d**\uff0c它"
    assert process("!!! note \"标题\"\n") == "!!! note \"标题\"\n"
    assert process("中\uff09,xgboost") == "中\uff09\uff0cxgboost"
    assert process("### 屏障阶段尝试(ContextBarrierId) { #barrierId }\n") == "### 屏障阶段尝试\uff08ContextBarrierId\uff09 { #barrierId }\n"
    assert process("当 mapper 数 * shuffle 分区数大于,按 mapper 数 * 分区数") == "当 mapper 数 * shuffle 分区数大于\uff0c按 mapper 数 * 分区数"
    assert process("如果有 executor,`schedule` 会") == "如果有 executor\uff0c`schedule` 会"
    assert process("1. **扩容策略**:有任务时") == "1. **扩容策略**\uff1a有任务时"
    assert process("默认值:`a,b`, `c`") == "默认值\uff1a`a,b`, `c`"
    assert process("系列 \"The Internals Of\" 系列,请访问 [\"The Of\" 书](u)") == "系列 \"The Internals Of\" 系列\uff0c请访问 [\"The Of\" 书](u)"
    assert process("这是一个\"总称\",涵盖") == "这是一个\u201c总称\u201d\uff0c涵盖"
    assert process("* (视频)[K](u)") == "* \uff08视频\uff09[K](u)"
    assert process("> (Spark 的目标)") == "> \uff08Spark 的目标\uff09"
    assert process("对象 (分布在上) 之上") == "对象\uff08分布在上\uff09之上"
    assert process("我是 [J](u),\n一名") == "我是 [J](u)\uff0c\n一名"
    assert process("## (为 reduce 任务)读取 { #read }\n") == "## \uff08为 reduce 任务\uff09读取 { #read }\n"
    assert process("== [[insertAll]] (从迭代器)插入\n") == "== [[insertAll]] \uff08从迭代器\uff09插入\n"
    assert process("会使用 `x`:……FIXME") == "会使用 `x`\uff1a\u2026\u2026FIXME"
    assert process("每个 RDD:如果是 a:b 和 http://x") == "每个 RDD\uff1a如果是 a:b 和 http://x"
    assert process("    \uff08打开标志 `eager`\uff09执行算子 `X` 时") == "    \uff08打开标志 `eager`\uff09执行算子 `X` 时"  # 提示框内的缩进不能吃掉
    assert process("    * \uff08仅限\uff09中文") == "    * \uff08仅限\uff09中文"
    print("selfcheck ok")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        selfcheck()
    for path in sys.argv[1:]:
        with open(path, encoding="utf-8") as f:
            src = f.read()
        new = process(src)
        if new != src:
            with open(path, "w", encoding="utf-8") as f:
                f.write(new)
            print("fixed", path)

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
    out = []
    for i, (kind, s) in enumerate(parts):
        if kind == "t":
            s = re.sub(rf"(?<=[{CJK}]),|,(?=[{CJK}])", "\uff0c", s)
            s = re.sub(rf"(?<=[{CJK}]);", "\uff1b", s)
            s = re.sub(rf"(?<=[{CJK}])\?", "\uff1f", s)
            s = re.sub(rf"(?<=[{CJK}])!(?!\[)", "\uff01", s)
            s = re.sub(rf"(?<=[{CJK}\uff09]):(?!//)", "\uff1a", s)
            s = re.sub(rf";(?=[{CJK}])", "\uff1b", s)
        out.append(s)
    return "".join(out)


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
        if m.start() >= start and not code[m.start()] and len(m.group(0)) in runs:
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
    chars, stack = list(line), []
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
            if near or re.search(rf"[{CJK}]", re.sub(r"\]\([^)]*\)|`[^`]*`", "", inner)):
                chars[i], chars[k] = "\uff08", "\uff09"
    return "".join(chars)


def fix_url_brackets(line: str) -> str:
    # https://x[文字] → [文字](https://x);原文这种 AsciiDoc 写法在 MkDocs 下本来就是坏链接
    return re.sub(r"(?<![(\[<])(https?://[^\s\[\]()<>]+)\[([^\]\n]+)\]", r"[\2](\1)", line)


def process(src: str) -> str:
    out, fence = [], None
    for line in src.splitlines(keepends=True):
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
        line = fix_parens(line)
        line = fix_prose(line)
        out.append(line)
    return "".join(out)


def selfcheck():
    assert process("是一个**框架**,带有") == "是一个 **框架**，带有"
    assert process("驱动(driver)和 `a,b` 以及 [x](y.md#a,b)") == "驱动（driver）和 `a,b` 以及 [x](y.md#a,b)"
    assert process("见 https://a.b/c_d[少即是多]。") == "见 [少即是多](https://a.b/c_d)。"
    assert process("```\n中文,代码\n```\n") == "```\n中文,代码\n```\n"
    assert process("[运行 X](并为 Y)") == "[运行 X](并为 Y)"  # 已是链接语法的不动,交给 linkdiff 检查
    assert process("{{ book.title }},内部") == "{{ book.title }}，内部"
    assert process("例如**甲**和**乙**\u3002") == "例如 **甲** 和 **乙**\u3002"
    assert process("对象(分布在[分区](a.md)上)之上") == "对象\uff08分布在[分区](a.md)上\uff09之上"
    assert process("如下所示(`sc` 是实例):") == "如下所示\uff08`sc` 是实例\uff09\uff1a"
    assert process("[分区](a.md)数组") == "[分区](a.md)数组"
    assert process("是一个 **框架 **,带有（主要是）** 引擎**,可以") == "是一个 **框架**\uff0c带有\uff08主要是\uff09**引擎**\uff0c可以"
    assert process("提供 *批处理 *、* 交互式* 和 *流*") == "提供 *批处理*\u3001*交互式* 和 *流*"
    assert process("** driver 一旦终止") == "** driver 一旦终止"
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

"""把页面中残留的 AsciiDoc 语法转换为 MkDocs Material 的 Markdown(原地改写)。

处理:标题 == / ===、锚点 [[id]]、交叉引用 <<id, 文字>> 和 x.md#id[文字]、
URL[文字]、[source] + ---- 代码块、[NOTE] ==== 块与 NOTE: 前缀、|=== 表格、
.标题、<1> 注解、** / . 列表、image::、{java-javadoc-url}。
无法处理的写法(定义列表 term::、+ 续行、// 注释)只报告,不改动。

用法: python -I tools/adoc2md.py docs/a.md docs/b.md ...
      python -I tools/adoc2md.py            (自检)
"""
import collections
import os
import posixpath
import re
import sys

ROOT = "docs"
ADM = {"NOTE": "note", "TIP": "tip", "CAUTION": "caution", "WARNING": "warning", "IMPORTANT": "important"}
ADM_RE = "|".join(ADM)
FENCE_RE = re.compile(r"^(\s*)(`{3,}|~{3,})")
HEAD_RE = re.compile(r"^(=+) (?!\")(.+?)\s*$")
ANCHOR_RE = re.compile(r"\[\[([A-Za-z0-9_.:-]+)(?:,[^\]]*)?\]\]")
ATTR_ID_RE = re.compile(r"\s*\{ #([^}\s]+) \}\s*$")
TITLE_RE = re.compile(r"^\.(?=[^\s.])(.+)$")
BLOCK_ATTR_RE = re.compile(r"^\[(?:cols|options|width|format|frame|grid|%)[^\]]*\]\s*$")
# 旧版(Antora)页名 → 本书现有页面
ALIAS = {
    "spark-local.md": "local/index.md",
    "spark-barrier-execution-mode.md": "barrier-execution-mode/index.md",
    "spark-webui.md": "webui/index.md",
    "spark-webui-properties.md": "webui/configuration-properties.md",
    "spark-metrics-properties.md": "metrics/configuration-properties.md",
    "spark-api.md": "rest/index.md",
}
ZH = "一-鿿\u3000-\u303f\uff00-\uffef"
SOURCE_RE = re.compile(r"^\[source(?:,\s*([\w+#-]+))?[^\]]*\]\s*$")


class Index:
    """docs 下全部文件,用于解析 AsciiDoc 交叉引用的目标页。"""

    def __init__(self, root=ROOT):
        self.root = root
        self.files = set()
        self.by_name = collections.defaultdict(list)
        for dp, _, fs in os.walk(root):
            for f in fs:
                rel = posixpath.relpath(posixpath.join(dp, f), root)
                self.files.add(rel)
                self.by_name[f].append(rel)
        self.titles = {}

    def title(self, rel):
        if rel not in self.titles:
            t = posixpath.splitext(posixpath.basename(rel))[0]
            try:
                with open(posixpath.join(self.root, rel), encoding="utf-8") as f:
                    for line in f:
                        m = re.match(r"^(?:#|=+) (.+)$", line)
                        if m and "{{" not in line:
                            t = ATTR_ID_RE.sub("", ANCHOR_RE.sub("", m.group(1))).strip() or t
                            break
            except OSError:
                pass
            self.titles[rel] = t
        return self.titles[rel]

    def _pick(self, name, cur, mod):
        hits = self.by_name.get(name, [])
        if len(hits) > 1:
            for d in (posixpath.dirname(cur), mod or "", ""):
                near = [h for h in hits if posixpath.dirname(h) == d]
                if len(near) == 1:
                    return near[0]
            return None
        return hits[0] if hits else None

    def resolve(self, target, cur):
        """target 形如 scheduler:Foo.md 或 ../x/Foo.md(不含 #);返回 docs 下的相对路径或 None。"""
        mod = None
        if ":" in target:
            mod, target = target.split(":", 1)
        if posixpath.basename(target) in ALIAS:
            return ALIAS[posixpath.basename(target)]
        cands = []
        if mod:
            for m in (mod, mod[len("spark-"):] if mod.startswith("spark-") else None, ""):
                if m is not None:
                    cands.append(posixpath.normpath(posixpath.join(m, target)))
        else:
            cands.append(posixpath.normpath(posixpath.join(posixpath.dirname(cur), target)))
            cands.append(posixpath.normpath(target.lstrip("./")))
        for c in cands:
            if c in self.files:
                return c
        tail = re.sub(r"^(\.\./|\./)+", "", target)
        if "/" in tail:
            hits = [f for f in self.files if f.endswith("/" + tail)]
            if len(hits) == 1:
                return hits[0]
        name = posixpath.basename(target)
        while True:
            hit = self._pick(name, cur, mod)
            if hit:
                return hit
            if "-" not in name.split(".")[0]:
                return None
            name = name.split("-", 1)[1]

    def link(self, rel, cur):
        return posixpath.relpath(rel, posixpath.dirname(cur) or ".")


class Converter:
    def __init__(self, index, cur, text):
        self.ix = index
        self.cur = cur  # docs 下的相对路径
        self.warn = []
        self.local_titles = {}
        for m in re.finditer(r"^=+ (.*\[\[([A-Za-z0-9_.:-]+)[^\]]*\]\].*)$", text, re.M):
            self.local_titles[m.group(2)] = ANCHOR_RE.sub("", m.group(1)).strip()
        body = re.sub(r"^```.*?^```", "", text, flags=re.M | re.S)
        body = re.sub(r"^----\n.*?^----$", "", body, flags=re.M | re.S)
        md_levels = [len(m) for m in re.findall(r"^(#{1,6}) ", body, re.M)]
        ad_levels = [len(m) for m in re.findall(r"^(=+) (?!\")", body, re.M)]
        if not ad_levels:
            self.shift = 0
        elif md_levels:  # 混合页:页标题已是 Markdown,AsciiDoc 的最高一级成为 ##
            self.shift = max(0, min(ad_levels) - 2)
        else:
            self.shift = min(ad_levels) - 1

    # ---------- 行内 ----------
    @staticmethod
    def wrap(label, out):
        """给生成的链接/文字加边界标记:以汉字开头/结尾时,稍后去掉与相邻汉字之间的空格。"""
        b = "\x01" if re.match(f"[{ZH}]", label) else "\x03"
        e = "\x02" if re.search(f"[{ZH}]$", label) else "\x04"
        return b + out + e

    def xref(self, target, frag, text):
        return self.wrap(*self._xref(target, frag, text))

    def _xref(self, target, frag, text):
        rel = self.ix.resolve(target, self.cur) if target else self.cur
        frag = frag.lstrip("#")
        if rel is None:
            self.warn.append(f"unresolved {target}")
            text = text or posixpath.splitext(posixpath.basename(target.split(":")[-1]))[0]
            return text, text
        if not text:
            text = (frag if frag else self.ix.title(rel)) if rel != self.cur else self.local_titles.get(frag, frag)
        if rel == self.cur:
            href = "#" + frag if frag else "#"
        else:
            href = self.ix.link(rel, self.cur) + ("#" + frag if frag else "")
        return text, f"[{text}]({href})"

    def inline(self, s):
        codes = []

        def keep(m):
            codes.append(m.group(0))
            return f"\x00{len(codes) - 1}\x00"

        s = s.replace("\\{", "{")  # AsciiDoc 属性转义(行内代码中同样生效)
        s = re.sub(r"\+\+(?!https?://)([^+\n]+?)\+\+", r"`\1`", s)  # ++直通文字++ → 行内代码
        s = re.sub(r"(`+)(?!\s*$).*?\1", keep, s)
        s = s.replace("{java-javadoc-url}", "{{ java.api }}")

        def url(m):
            u, t = m.group(1) or m.group(2), m.group(3)
            return f"[{t}]({u})" if t else f"<{u}>"
        s = re.sub(r"(?<![(<\"])(?:\+\+(https?://[^\s+]+)\+\+|((?:https?://|\{\{ [\w.]+ \}\})[^\s\[\]<>]+))\[([^\]]*)\]", url, s)

        def xref_angle(m):
            target, text = m.group(1).strip(), (m.group(2) or "").strip()
            if ".md" in target:
                path, _, frag = target.partition("#")
                return self.xref(path, frag, text)
            return self.xref("", target, text)
        s = re.sub(r"<<([^<>,\n]+?)(?:,([^<>\n]*))?>>", xref_angle, s)

        def xref_md(m):
            return self.xref(m.group(1), m.group(2) or "", m.group(3))
        s = re.sub(r"(?<![A-Za-z0-9_./:(\[-])((?:[a-z][\w-]*:)?[\w./-]*\.md)(#[^\s\[\]()]*)?"
                   r"\[((?:[^\[\]]|\[[^\[\]]*\])*)\]", xref_md, s)

        def image(m):
            return self.image(m.group(1), m.group(2))
        s = re.sub(r"image::?([\w./-]+\.(?:png|jpg|jpeg|gif|svg))\[([^\]]*)\]", image, s)
        s = ANCHOR_RE.sub(lambda m: f'<span id="{m.group(1)}"></span>', s)
        s = re.sub(f"(?<=[{ZH}]) \x01", "\x01", s)
        s = re.sub(f"\x02 (?=[{ZH}])", "\x02", s)
        s = s.replace("\x02 \x01", "\x02\x01")
        s = re.sub("(?<=[一-鿿])\x03", " \x03", s)  # 英文开头/结尾的链接与汉字之间留空格(项目惯例)
        s = re.sub("\x04(?=[一-鿿])", "\x04 ", s)
        s = re.sub("[\x01-\x04]", "", s)
        return re.sub(r"\x00(\d+)\x00", lambda m: codes[int(m.group(1))], s)

    def image(self, path, alt):
        alt = "" if "=" in alt else alt
        hits = [f for f in self.ix.files if f.startswith("images/") and f.endswith("/" + path.split("/")[-1])
                and (f.endswith("/" + path) or "/" not in path)]
        if len(hits) != 1:
            self.warn.append(f"image {path}")
            return f"![{alt}]({path})"
        return f"![{alt}]({self.ix.link(hits[0], self.cur)})"

    # ---------- 块 ----------
    def heading(self, m):
        level = max(1, len(m.group(1)) - self.shift)
        text = m.group(2)
        ids = ANCHOR_RE.findall(text)
        am = ATTR_ID_RE.search(text)
        if am:
            ids.append(am.group(1))
            text = text[:am.start()]
        text = self.inline(ANCHOR_RE.sub("", text).strip())
        if not ids:
            return "#" * level + " " + text
        spans = "".join(f'<span id="{i}"></span>' for i in ids[1:])
        return "#" * level + " " + spans + text + f" {{ #{ids[0]} }}"

    def table(self, body, attrs, title):
        cols, header = None, False
        if attrs:
            cm = re.search(r'cols="([^"]*)"', attrs)
            if cm:
                cols = 0
                for c in cm.group(1).split(","):
                    k = re.match(r"\s*(\d+)\*", c)
                    cols += int(k.group(1)) if k else 1
            header = "header" in attrs
        body = [re.sub(r"(^|(?<=\s))a(?=\|)", "", l) for l in body]  # 单元格前缀 a|(按 AsciiDoc 渲染)
        text = "\n".join(body)
        lines = [l for l in body if l.strip()]
        if cols is None:
            cols = len(re.findall(r"(?<!\\)\|", lines[0])) if lines else 1
        if not attrs or "options" not in attrs:
            header = bool(body) and body[0].strip() != "" and len(body) > 1 and body[1].strip() == "" \
                and len(re.findall(r"(?<!\\)\|", body[0])) == cols
        parts = re.split(r"(?<!\\)\|", text)
        if parts[0].strip():
            self.warn.append("table: text before first cell")
        cells = [p.strip("\n").strip() for p in parts[1:]]
        if len(cells) % cols:
            self.warn.append(f"table: {len(cells)} cells / {cols} cols")
        rows = [cells[i:i + cols] for i in range(0, len(cells), cols)]
        out = []
        if title:
            out += [f"**{self.inline(title)}**", ""]
        simple = header and all("\n" not in c and not re.match(r"(NOTE|TIP|CAUTION|WARNING|IMPORTANT):|\* |-{4}", c)
                                for r in rows for c in r)
        if simple:
            def row(r):
                return "| " + " | ".join(self.inline(c).replace("|", "\\|") for c in r) + " |"
            out.append(row(rows[0]))
            out.append("|" + "|".join("---" for _ in rows[0]) + "|")
            out += [row(r) for r in rows[1:]]
            return out
        out.append('<table markdown="1">')
        for n, r in enumerate(rows):
            out.append('<tr markdown="1">')
            for c in r:
                c = c.replace("\\|", "|")
                if n == 0 and header:
                    out.append(f'<th markdown="span">{self.inline(c)}</th>')
                else:
                    out += ['<td markdown="block">', ""] + self.blocks(c.split("\n")) + ["", "</td>"]
            out.append("</tr>")
        out.append("</table>")
        return out

    def blocks(self, lines):
        out = []
        i, n = 0, len(lines)
        title = attrs = lang = None

        def gap():
            if out and out[-1].strip():
                out.append("")

        def until(i, delim):
            j = i
            while j < n and lines[j].rstrip() != delim:
                j += 1
            if j == n:
                self.warn.append(f"unclosed {delim} at {i}")
            return lines[i:j], j + 1

        while i < n:
            l = lines[i]
            fm = FENCE_RE.match(l)
            if fm:
                j = i + 1
                while j < n and not lines[j].startswith(fm.group(1) + fm.group(2)):
                    j += 1
                out += lines[i:j + 1]
                i = j + 1
                continue
            if l.rstrip() == "----":
                code, i = until(i + 1, "----")
                gap()
                info = (lang or "") + (f' title="{title}"' if title else "")
                out += ["```" + info] + code + ["```"]
                title = attrs = lang = None
                continue
            sm = SOURCE_RE.match(l)
            if sm:
                lang = {"plaintext": "text", "options": ""}.get(sm.group(1), sm.group(1)) or ""
                lang = lang if lang != "options" else ""
                i += 1
                if i < n and FENCE_RE.match(lines[i]):
                    lang = None
                continue
            am = re.match(rf"^\[({ADM_RE})\]\s*$", l)
            if am or l.rstrip() == "====":
                kind = ADM[am.group(1)] if am else "example"
                if am and (i + 1 >= n or lines[i + 1].rstrip() != "===="):
                    j = i + 1
                    while j < n and lines[j].strip():
                        j += 1
                    inner, i = lines[i + 1:j], j
                else:
                    inner, i = until(i + (2 if am else 1), "====")
                gap()
                out.append(f"!!! {kind}" + (f' "{self.inline(title)}"' if title else ""))
                out.append("")
                out += [("    " + x) if x.strip() else "" for x in self.blocks(inner)]
                out.append("")
                title = None
                continue
            if BLOCK_ATTR_RE.match(l):
                attrs = l
                i += 1
                continue
            if l.rstrip() == "|===":
                body, i = until(i + 1, "|===")
                gap()
                out += self.table(body, attrs, title)
                out.append("")
                title = attrs = None
                continue
            tm = TITLE_RE.match(l)
            if tm and not l.startswith(".."):
                title = tm.group(1).strip()
                nxt = lines[i + 1] if i + 1 < n else ""
                if not (nxt.rstrip() in ("----", "====", "|===") or SOURCE_RE.match(nxt)
                        or BLOCK_ATTR_RE.match(nxt) or re.match(rf"^\[({ADM_RE})\]", nxt)):
                    gap()
                    out += [f"**{self.inline(title)}**", ""]
                    title = None
                i += 1
                continue
            hm = HEAD_RE.match(l)
            if hm:
                gap()
                out += [self.heading(hm), ""]
                i += 1
                continue
            nm = re.match(rf"^({ADM_RE}): (.*)$", l)
            if nm:
                j = i + 1
                while j < n and lines[j].strip() and not HEAD_RE.match(lines[j]):
                    j += 1
                para = [nm.group(2)] + lines[i + 1:j]
                gap()
                out += [f"!!! {ADM[nm.group(1)]}", ""] + ["    " + x for x in self.blocks(para)] + [""]
                i = j
                continue
            cm = re.match(r"^<(\d+)> (.*)$", l)
            if cm:
                if out and out[-1].startswith("```"):
                    out.append("")
                out.append(f"{cm.group(1)}. {self.inline(cm.group(2))}")
                i += 1
                continue
            lm = re.match(r"^(\*{2,}|\.+) (\S.*)$", l)
            if lm and not l.startswith("..."):
                depth = len(lm.group(1))
                prev = next((x for x in reversed(out) if x.strip()), "")
                in_list = re.match(r"^\s*([*-]|\d+\.) ", prev)
                marker = "1." if lm.group(1)[0] == "." else "*"
                indent = "    " * (depth - 1) if in_list else ""
                if not in_list and out and out[-1].strip():
                    out.append("")
                out.append(indent + marker + " " + self.inline(lm.group(2)))
                i += 1
                continue
            if re.match(r"^:[A-Za-z0-9_-]+:", l):  # AsciiDoc 文档属性(如 :page-toclevels:),无对应效果,删除
                i += 1
                continue
            if l.rstrip() == "+" or re.match(r"^// ", l) or re.match(r"^\S.*[^:]::( |$)", l):
                self.warn.append(f"manual: {l.strip()[:60]}")
            if re.match(r"^\s*<span id=\"[^\"]+\"></span>\s*$", self.inline(l)) and i + 1 < n \
                    and re.match(r"^(\* |\||=+ |#|\[|----)", lines[i + 1]):
                out += [self.inline(l), ""]
                i += 1
                continue
            out.append(self.inline(l))
            i += 1
        return out

    def run(self, text):
        lines = text.split("\n")
        # 译文阶段为保住 setext 假标题的 id 而加的 { #id }(紧挨 ====/---- 定界行),转换后已无意义
        for k in range(len(lines) - 1):
            if lines[k + 1].rstrip() in ("====", "----") and not re.match(r"^#{1,6} ", lines[k]):
                lines[k] = ATTR_ID_RE.sub("", lines[k])
        out = self.blocks(lines)
        res = "\n".join(out)
        res = re.sub(r"\n{3,}", "\n\n", res).rstrip("\n")
        return res + ("\n" if text.endswith("\n") else "")


def convert(text, cur, index):
    c = Converter(index, cur, text)
    return c.run(text), c.warn


def selfcheck():
    ix = Index.__new__(Index)
    ix.root = "/nonexistent"
    ix.files = {"webui/WebUIPage.md", "webui/SparkUI.md", "scheduler/TaskSchedulerImpl.md",
                "rdd/index.md", "index.md", "images/webui/a.png"}
    ix.by_name = collections.defaultdict(list)
    for f in ix.files:
        ix.by_name[posixpath.basename(f)].append(f)
    ix.titles = {}
    cv = lambda s, cur="webui/X.md": convert(s, cur, ix)[0]
    assert cv("== [[X]] X\n\n=== [[render]] `render` Method\n") == "# X { #X }\n\n## `render` Method { #render }\n"
    assert cv("`A` is a spark-webui-WebUIPage.md#prefix[prefix] and scheduler:TaskSchedulerImpl.md[]") == \
        "`A` is a [prefix](WebUIPage.md#prefix) and [TaskSchedulerImpl](../scheduler/TaskSchedulerImpl.md)"
    assert cv("见 <<render, 渲染>> 和 <<SparkUI.md#, UI>>，yarn/x.md[YARN]") == \
        "见[渲染](#render)和 [UI](SparkUI.md)，YARN"
    assert cv("[source, scala]\n----\nval a = 1\n----\n") == "```scala\nval a = 1\n```\n"
    assert cv("[NOTE]\n====\n参见 <<a, A>>。 { #refer-to }\n====\n") == "!!! note\n\n    参见 [A](#a)。\n"
    assert cv("NOTE: 第一行\n第二行\n\n下一段") == "!!! note\n\n    第一行\n    第二行\n\n下一段"
    assert cv("* [[parent]] 父 `x`") == '* <span id="parent"></span> 父 `x`'
    assert cv("`[[not]]` 和 `a.md[b]`") == "`[[not]]` 和 `a.md[b]`"
    assert cv('[cols="1,2",options="header"]\n|===\n| 名称 | 描述\n| `a` | 一\n|===\n') == \
        "| 名称 | 描述 |\n|---|---|\n| `a` | 一 |\n"
    t = cv('.标题\n[cols="1,2",options="header"]\n|===\n| 名称\n| 描述\n\n| a\n| 第一段\n\n第二段\n|===\n')
    assert t.startswith("**标题**\n\n<table markdown=\"1\">") and "<td markdown=\"block\">\n\n第一段\n\n第二段\n\n</td>" in t, t
    assert cv("image::a.png[align=\"center\"]") == "![](../images/webui/a.png)"
    assert cv("参见 https://a.b/c[文字]") == "参见 [文字](https://a.b/c)"
    assert cv("=== \"Scala\"\n\n    x") == "=== \"Scala\"\n\n    x"
    assert cv("* a\n** b") == "* a\n    * b"
    assert cv("# T\n\n=== [[a]] A\n") == "# T\n\n## A { #a }\n"
    assert cv("按 <<a, 次数>> <<b, 创建>>") == "按[次数](#a)[创建](#b)"
    assert cv("= T\n:page-toclevels: -1\n\n正文") == "# T\n\n正文"
    assert cv("一个 webui:SparkUI.md[++RDD[T]++]") == "一个 [`RDD[T]`](SparkUI.md)"
    assert cv("可以<<FIXME, FIXME>>，见<<b, `b`>>时") == "可以 [FIXME](#FIXME)，见 [`b`](#b) 时"
    assert cv('[cols="1,2",options="header"]\n|===\n| A | B\n| x\na| y\n|===\n') == "| A | B |\n|---|---|\n| x | y |\n"
    assert cv("# T\n\n## B\n\n=== [[a]] A\n") == "# T\n\n## B\n\n## A { #a }\n"
    assert cv("默认 `$\\{X}` 和 $\\{SPARK_HOME}/conf") == "默认 `${X}` 和 ${SPARK_HOME}/conf"
    assert cv("Java {java-javadoc-url}/java/A.html[执行器]，") == "Java [执行器]({{ java.api }}/java/A.html)，"
    assert cv("当 yarn/x.md[创建 Client] 时，参见 <<a, 日志>> 。见 <<b, `b`>> 时") == "当创建 Client 时，参见[日志](#a)。见 [`b`](#b) 时"
    assert cv("rdd:index.md[RDD]", "SparkContext.md") == "[RDD](rdd/index.md)"
    ix.files.add("tools/spark-submit/index.md")
    assert cv("spark-submit/index.md#x[S]", "driver.md") == "[S](tools/spark-submit/index.md#x)"
    print("selfcheck ok")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        selfcheck()
        sys.exit()
    ix = Index()
    for path in sys.argv[1:]:
        cur = posixpath.relpath(path, ROOT)
        with open(path, encoding="utf-8") as f:
            src = f.read()
        new, warn = convert(src, cur, ix)
        for w in warn:
            print(f"WARN {path}: {w}")
        if new != src:
            with open(path, "w", encoding="utf-8") as f:
                f.write(new)
            print("converted", path)

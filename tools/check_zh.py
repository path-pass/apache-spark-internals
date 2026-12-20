"""逐页验收中文译文(对照原文提交和英文原版构建结果)。

用法:
    python -I tools/check_zh.py --orig 512b4b15e --base <英文原版 site 目录> --site <中文 site 目录> docs/a.md docs/b.md ...

<中文 site 目录> 需要先用 mkdocs build -d 构建好。每页检查:
  code     代码块内容与原文逐字一致
  links    Markdown 链接/图片目标与原文一致(只报缺失;多出来的单独列出)
  ids      原文渲染出的 HTML id 一个不少,且没有重复 id
  hrefs    渲染后的站内链接目标页/锚点存在(只报原文没有的新问题)
  emph     <strong>/<em> 数量不少于原文,正文里没有新增的字面星号
  punct    紧挨汉字的半角标点(链接目标后的 ) 除外)
有任何问题时退出码为 1。
"""
import argparse
import collections
import pathlib
import posixpath
import re
import subprocess
import sys
import urllib.parse

CJK = r"一-鿿"
FENCE = re.compile(r"^```[^\n]*\n(.*?)^```", re.S | re.M)
MDLINK = re.compile(r"\]\(([^)\s]*)")
ID = re.compile(r'\sid="?([^"\s>]+)')
HREF = re.compile(r'href="?([^"\s>]+)')


def html_path(md: str) -> str:
    p = md[len("docs/"):] if md.startswith("docs/") else md
    p = p[:-3]
    if p == "index":
        return "index.html"
    if p.endswith("/index"):
        return p[: -len("index")] + "index.html"
    return p + "/index.html"


def article(html: str) -> str:
    return html.split("<article", 1)[-1].split("</article>", 1)[0]


def bad_hrefs(root: pathlib.Path, page: str, cache: dict) -> set:
    def ids(f):
        if f not in cache:
            cache[f] = set(ID.findall(f.read_text(encoding="utf-8"))) if f.exists() else None
        return cache[f]
    bad = set()
    for href in HREF.findall(article((root / page).read_text(encoding="utf-8"))):
        if re.match(r"^[a-z]+:", href) or href.startswith("//"):
            continue
        path, _, frag = urllib.parse.unquote(href).partition("#")
        target = root / posixpath.normpath(posixpath.join(posixpath.dirname(page), path)) if path else root / page
        if target.is_dir() or not target.suffix:
            target = target / "index.html"
        t = ids(target)
        if t is None or (frag and frag not in t):
            bad.add(href)
    return bad


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--orig", required=True)
    ap.add_argument("--base", required=True, type=pathlib.Path)
    ap.add_argument("--site", required=True, type=pathlib.Path)
    ap.add_argument("pages", nargs="+")
    a = ap.parse_args()
    failed = 0
    cb, cs = {}, {}
    for md in a.pages:
        problems = []
        orig = subprocess.run(["git", "show", f"{a.orig}:{md}"], capture_output=True, text=True, check=True).stdout
        new = pathlib.Path(md).read_text(encoding="utf-8")
        if FENCE.findall(orig) != FENCE.findall(new):
            problems.append("code: 代码块与原文不一致")
        heads = lambda t: len(re.findall(r"^#{1,6} ", FENCE.sub("", t.replace("\xa0", " ")), re.M))
        if heads(orig) != heads(new):
            problems.append(f"heading: 标题数 {heads(orig)}→{heads(new)}")
        inline = lambda t: collections.Counter(re.findall(r"(?<!`)`[^`\n]+`(?!`)", FENCE.sub("", t.replace("\xa0", " "))))
        gone = sorted(set(inline(orig)) - set(inline(new)))  # 次数减少可能是省略重复主语,整个消失才是被改动
        if gone:
            problems.append(f"code: 行内代码缺失 {gone}")
        lo, ln = collections.Counter(MDLINK.findall(orig)), collections.Counter(MDLINK.findall(new))
        if lo - ln:
            problems.append(f"links: 缺失 {dict(lo - ln)}")
        extra = dict(ln - lo)
        hp = html_path(md)
        hb = (a.base / hp).read_text(encoding="utf-8")
        hs = (a.site / hp).read_text(encoding="utf-8")
        ib, is_ = ID.findall(hb), ID.findall(hs)
        lost = set(ib) - set(is_)
        dup = [k for k, v in collections.Counter(is_).items() if v > 1 and collections.Counter(ib)[k] < v]
        if lost:
            problems.append(f"ids: 丢失 {sorted(lost)}")
        if dup:
            problems.append(f"ids: 新增重复 {dup}")
        nb = bad_hrefs(a.site, hp, cs) - bad_hrefs(a.base, hp, cb)
        if nb:
            problems.append(f"hrefs: 新增坏链接 {sorted(nb)}")
        for tag in ("strong", "em"):
            b, s = hb.count(f"<{tag}>"), hs.count(f"<{tag}>")
            if s != b:
                problems.append(f"emph: <{tag}> {b}→{s}")
        sb, ss = article(hb).count("*"), article(hs).count("*")
        if ss > sb:
            problems.append(f"emph: 字面星号 {sb}→{ss}")
        body = FENCE.sub("", new)
        body = re.sub(r"`[^`\n]*`", "", body)
        body = re.sub(r"\]\([^)]*\)", "]", body)
        punct = re.findall(rf"[{CJK}][,;:?!(]|[,;)][{CJK}]", body)
        zh = re.sub(r"`[^`\n]*`", "\x00", FENCE.sub("", new))
        zh = re.sub(r"\]\([^)]*\)", "]", zh)
        punct += [m for l in zh.split("\n") if re.search(rf"[{CJK}]", l)
                  for m in re.findall(rf",(?![\s\d])|(?<=[*_\x00]):(?![\s/])|(?:(?<=\])|(?<=>>)):(?![\s/])|(?<=\])\.(?=\s*$)|(?<=[A-Za-z]):(?=[{CJK}…])|(?<=[A-Za-z0-9])\((?=\x00)", l)]
        if punct:
            problems.append(f"punct: 半角标点 {len(punct)} 处")
        status = "OK " if not problems else "BAD"
        print(f"{status} {md}" + (f"  (多出链接 {len(extra)} 个)" if extra else ""))
        for p in problems:
            print(f"      {p}")
        failed += bool(problems)
    print(f"\n{len(a.pages) - failed}/{len(a.pages)} 页通过")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

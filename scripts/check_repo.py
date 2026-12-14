import argparse
import ast
import glob
import io
import os
import re
import subprocess
import sys
import tokenize

STD_SKIP = {
    "ConnectionResetError",
    "StopAsyncIteration",
    "NotImplementedError",
    "TemporaryDirectory",
    "StreamingResponse",
    "PlainTextResponse",
}

ALLOW_MOD = {
    "__init__.py": set(),
    "providers.py": set(),
    "db.py": set(),
    "runtime.py": {"db"},
    "gateway.py": {"db", "providers", "runtime"},
    "replay_eval.py": {"db", "gateway"},
    "app.py": {"db", "gateway", "replay_eval"},
}


def split_words(ident):
    s = ident.strip("_")
    if not s:
        return []
    words = []
    for p in [x for x in s.split("_") if x]:
        sub = re.findall(r"[A-Z]+(?=[A-Z][a-z]|$)|[A-Z]?[a-z]+|[0-9]+", p)
        words.extend(sub if sub else [p])
    return words


def chk_comments(root):
    py_files = sorted(
        glob.glob(os.path.join(root, "backend", "*.py"))
        + glob.glob(os.path.join(root, "tests", "*.py"))
        + glob.glob(os.path.join(root, "scripts", "*.py"))
    )
    bad = []
    for f in py_files:
        raw = open(f, encoding="utf-8").read()
        c_cnt = sum(1 for t in tokenize.generate_tokens(io.StringIO(raw).readline) if t.type == tokenize.COMMENT)
        tree = ast.parse(raw)
        d_cnt = 0
        for node in ast.walk(tree):
            if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                if ast.get_docstring(node) is not None:
                    d_cnt += 1
        if c_cnt or d_cnt:
            bad.append(f"{os.path.relpath(f, root)}(c={c_cnt},d={d_cnt})")
    html_p = os.path.join(root, "frontend", "index.html")
    html = open(html_p, encoding="utf-8").read()
    hc = len(re.findall(r"<!--[\s\S]*?-->", html))
    if hc:
        bad.append(f"frontend/index.html(c={hc})")
    if bad:
        return False, "comments found: " + ", ".join(bad)
    return True, f"0 comments across {len(py_files) + 1} code files"


def chk_names(root):
    py_files = sorted(
        glob.glob(os.path.join(root, "backend", "*.py"))
        + glob.glob(os.path.join(root, "tests", "*.py"))
        + glob.glob(os.path.join(root, "scripts", "*.py"))
    )
    bad = {}
    for f in py_files:
        tree = ast.parse(open(f, encoding="utf-8").read())
        for node in ast.walk(tree):
            names = []
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                names.append(node.name)
                if hasattr(node, "args"):
                    for a in node.args.args + node.args.kwonlyargs:
                        names.append(a.arg)
            elif isinstance(node, ast.Name):
                names.append(node.id)
            elif isinstance(node, ast.Attribute):
                names.append(node.attr)
            for n in names:
                if n in STD_SKIP or n.startswith("__"):
                    continue
                if len(split_words(n)) > 3 or len(n) >= 22:
                    bad.setdefault(n, set()).add(os.path.relpath(f, root))
    if bad:
        items = [f"{k}@{sorted(v)}" for k, v in sorted(bad.items())[:8]]
        return False, f"{len(bad)} verbose names: " + "; ".join(items)
    return True, f"0 verbose identifiers across {len(py_files)} py files"


def chk_xss(root):
    html = open(os.path.join(root, "frontend", "index.html"), encoding="utf-8").read()
    for pat in ["innerHTML", "insertAdjacentHTML", "onclick=", "onchange="]:
        if pat in html:
            return False, f"unsafe DOM pattern found: {pat}"
    return True, "frontend uses createElement/textContent/addEventListener"


def chk_bounds(root):
    files = sorted(glob.glob(os.path.join(root, "backend", "*.py")))
    bad = []
    for f in files:
        name = os.path.basename(f)
        if name not in ALLOW_MOD:
            bad.append(f"unregistered module: backend/{name}")
            continue
        tree = ast.parse(open(f, encoding="utf-8").read())
        rel_mods = set()
        uses_sql = False
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for al in node.names:
                    if al.name == "sqlite3":
                        uses_sql = True
            elif isinstance(node, ast.ImportFrom):
                if node.module == "sqlite3":
                    uses_sql = True
                if node.level > 0 and node.module:
                    rel_mods.add(node.module.split(".")[0])
        extra = rel_mods - ALLOW_MOD[name]
        if extra:
            bad.append(f"backend/{name} forbidden import: {sorted(extra)}")
        if name != "db.py" and uses_sql:
            bad.append(f"backend/{name} directly imports sqlite3")
    if bad:
        return False, "; ".join(bad)
    return True, f"{len(files)} backend files comply with layered boundaries"


def chk_clean(root):
    left = glob.glob(os.path.join(root, "data", "test_*"))
    if left:
        return False, f"leftover temp files: {left}"
    pats = [r"25032", r"文件管理", r"ghp_", r"\bgpt\b", r"\bcodex\b"]
    hits = []
    for cur, dirs, files in os.walk(root):
        dirs[:] = [d for d in dirs if d not in (".git", "__pycache__", ".pytest_cache")]
        for fn in files:
            if fn.endswith(".db") or fn == "check_repo.py":
                continue
            fp = os.path.join(cur, fn)
            txt = open(fp, encoding="utf-8", errors="ignore").read()
            for p in pats:
                if re.search(p, txt, re.I):
                    hits.append(f"{os.path.relpath(fp, root)}:{p}")
    if hits:
        return False, "forbidden traces found: " + ", ".join(hits[:6])
    return True, "0 leftover files and 0 sensitive traces"


def chk_pytest(root):
    r = subprocess.run(
        [sys.executable, "-m", "pytest", "-q"],
        cwd=root,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if r.returncode != 0:
        return False, (r.stdout + "\n" + r.stderr).strip()[-300:]
    m = re.search(r"(\d+)\s+passed", r.stdout)
    cnt = m.group(1) if m else "?"
    return True, f"{cnt} pytest cases passed"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-tests", action="store_true")
    args = ap.parse_args()

    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    gates = [
        ("G1_COMMENTS", chk_comments),
        ("G2_SHORT_NAMES", chk_names),
        ("G3_NO_XSS_DOM", chk_xss),
        ("G4_BOUNDARIES", chk_bounds),
        ("G5_CLEANLINESS", chk_clean),
    ]
    if not args.skip_tests:
        gates.append(("G6_PYTEST", chk_pytest))

    fails = 0
    for name, fn in gates:
        ok, msg = fn(root)
        tag = "PASS" if ok else "FAIL"
        print(f"[{tag}] {name}: {msg}")
        if not ok:
            fails += 1

    print(f"=== REPO CHECK: {len(gates) - fails}/{len(gates)} passed ===")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()

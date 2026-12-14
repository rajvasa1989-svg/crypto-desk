"""AST DAG inspector: verifies 0 cycles, 0 upward layer imports, and 0 duplicate top-level funcs."""

from __future__ import annotations

import ast
from collections import defaultdict
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent

LAYER_RANK: dict[str, int] = {
    "config": 0,
    "core": 1,
    "feed": 2,
    "strategy": 3,
    "execution": 4,
    "dashboard": 5,
    "daemon": 6,
}

IGNORED_DIRS = {".venv", "__pycache__", ".pytest_cache", ".ruff_cache", "snapshots", "tests", "research"}


def _iter_project_py_files() -> list[Path]:
    files: list[Path] = []
    for path in sorted(ROOT_DIR.rglob("*.py")):
        rel_parts = path.relative_to(ROOT_DIR).parts
        if any(part in IGNORED_DIRS or part.startswith(".") for part in rel_parts):
            continue
        files.append(path)
    return files


def _module_name(path: Path) -> str:
    rel = path.relative_to(ROOT_DIR).with_suffix("")
    parts = list(rel.parts)
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def _layer_of(mod: str) -> int | None:
    top = mod.split(".")[0]
    return LAYER_RANK.get(top)


def _extract_internal_imports(path: Path, mod_name: str) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imports: set[str] = set()
    pkg_parts = mod_name.split(".")[:-1] if path.name != "__init__.py" else mod_name.split(".")
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.split(".")[0]
                if top in LAYER_RANK:
                    imports.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                base = pkg_parts[: len(pkg_parts) - (node.level - 1)]
                target = ".".join([*base, node.module]) if node.module else ".".join(base)
            else:
                target = node.module or ""
            top = target.split(".")[0] if target else ""
            if top in LAYER_RANK:
                imports.add(target)
    return imports


def test_zero_circular_imports_and_upward_edges() -> None:
    py_files = _iter_project_py_files()
    assert py_files, "Expected project Python files to inspect"

    graph: dict[str, set[str]] = {}
    upward_violations: list[str] = []

    for path in py_files:
        mod = _module_name(path)
        src_layer = _layer_of(mod)
        deps = _extract_internal_imports(path, mod)
        graph[mod] = deps
        for dep in deps:
            dst_layer = _layer_of(dep)
            if src_layer is not None and dst_layer is not None and dst_layer > src_layer:
                upward_violations.append(f"{mod} (L{src_layer}) -> {dep} (L{dst_layer})")

    assert not upward_violations, f"Upward layer imports detected: {upward_violations}"

    # DFS cycle detection
    visiting: set[str] = set()
    visited: set[str] = set()
    cycles: list[str] = []

    def dfs(node: str, trail: list[str]) -> None:
        visiting.add(node)
        for nxt in graph.get(node, ()):
            if nxt in visiting:
                cycles.append(" -> ".join([*trail, nxt]))
            elif nxt not in visited and nxt in graph:
                dfs(nxt, [*trail, nxt])
        visiting.remove(node)
        visited.add(node)

    for node in graph:
        if node not in visited:
            dfs(node, [node])

    assert not cycles, f"Circular imports detected: {cycles}"


def test_zero_duplicate_top_level_functions() -> None:
    locations: dict[str, list[str]] = defaultdict(list)
    for path in _iter_project_py_files():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        rel = str(path.relative_to(ROOT_DIR))
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                locations[node.name].append(rel)

    duplicates = {name: paths for name, paths in locations.items() if len(paths) > 1}
    assert not duplicates, f"Duplicate top-level functions found: {duplicates}"

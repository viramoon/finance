"""Check the directional dependency graph of the canonical Python packages."""

import argparse
import ast
from collections import Counter
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
from importlib.util import resolve_name
from pathlib import Path
import sys


PACKAGE = "fertile_finance"
LAYER_DIRECTORIES = {"core": "core", "data": "data_layer", "domain": "domain", "runtime": "runtime"}
LAYERS = tuple(LAYER_DIRECTORIES)
RANK = {layer: rank for rank, layer in enumerate(LAYERS)}
DEFAULT_ROOT = Path(__file__).resolve().parents[1] / "python" / PACKAGE


@dataclass(frozen=True)
class Module:
    name: str
    layer: str
    package: str
    package_init: bool
    path: Path


def find_modules(root):
    modules = {}
    for layer, directory in LAYER_DIRECTORIES.items():
        for path in sorted((root / directory).rglob("*.py")):
            parts = path.relative_to(root).with_suffix("").parts
            package_init = parts[-1] == "__init__"
            name = ".".join((PACKAGE, *(parts[:-1] if package_init else parts)))
            package = name if package_init else name.rpartition(".")[0]
            modules[name] = Module(name, layer, package, package_init, path)
    return modules


def import_names(node, package, modules):
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    base = node.module or ""
    if node.level:
        base = resolve_name("." * node.level + base, package)
    if base != PACKAGE and base not in modules:
        return [base]
    # A package import can refer to a submodule or to an exported object.
    return [
        f"{base}.{alias.name}" if f"{base}.{alias.name}" in modules else base
        for alias in node.names
    ]


def literal_dynamic_imports(nodes, package):
    """Include common literal importlib calls without running any module."""
    importlib_names = {"importlib"}
    import_functions = {"__import__"}
    for node in nodes:
        if isinstance(node, ast.Import):
            importlib_names.update(
                alias.asname or alias.name for alias in node.names if alias.name == "importlib"
            )
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module == "importlib":
            import_functions.update(
                alias.asname or alias.name for alias in node.names if alias.name == "import_module"
            )

    for node in nodes:
        if not isinstance(node, ast.Call) or not node.args:
            continue
        function = node.func
        direct = isinstance(function, ast.Name) and function.id in import_functions
        attribute = (
            isinstance(function, ast.Attribute) and function.attr == "import_module"
            and isinstance(function.value, ast.Name) and function.value.id in importlib_names
        )
        target = node.args[0]
        if not (direct or attribute) or not isinstance(target, ast.Constant) or not isinstance(target.value, str):
            continue
        if target.value.startswith("."):
            anchor = node.args[1] if len(node.args) > 1 else None
            anchor = next((kw.value for kw in node.keywords if kw.arg == "package"), anchor)
            namespace = anchor.value if isinstance(anchor, ast.Constant) and isinstance(anchor.value, str) else package
            yield node.lineno, resolve_name(target.value, namespace)
        else:
            yield node.lineno, target.value


def extract_imports(module, modules):
    tree = ast.parse(module.path.read_text(encoding="utf-8"), filename=str(module.path))
    # walk considers imports in functions, try branches, and TYPE_CHECKING blocks.
    nodes = tuple(ast.walk(tree))
    imports = {
        (node.lineno, target)
        for node in nodes
        if isinstance(node, (ast.Import, ast.ImportFrom))
        for target in import_names(node, module.package, modules)
    }
    imports.update(literal_dynamic_imports(nodes, module.package))
    return sorted(imports)


def cycle(graph):
    try:
        tuple(TopologicalSorter(graph).static_order())
    except CycleError as error:
        return tuple(error.args[1])
    return ()


def check(root):
    modules = find_modules(root)
    graph = {name: set() for name in modules}
    issues = []
    counts = Counter()
    sites = 0
    for layer in LAYERS:
        counts[layer] = sum(module.layer == layer and not module.package_init for module in modules.values())
        if not counts[layer]:
            issues.append(f"Missing implementation modules in {root / LAYER_DIRECTORIES[layer]}")

    for module in modules.values():
        try:
            imports = extract_imports(module, modules)
        except (ImportError, OSError, SyntaxError, UnicodeError) as error:
            issues.append(f"{module.path}: {error}")
            continue

        for line, target in imports:
            if target != PACKAGE and not target.startswith(PACKAGE + "."):
                continue
            dependency = modules.get(target)
            if dependency is None:
                issues.append(f"{module.path}:{line}: {module.name} imports noncanonical or unknown module {target}")
                continue
            # A same-package `from . import child` names the child directly.
            # Reading an exported attribute from its own package is still an edge.
            graph[module.name].add(target)
            sites += 1
            if RANK[module.layer] < RANK[dependency.layer]:
                issues.append(f"{module.path}:{line}: upward import {module.name} -> {target}")

    matrix = Counter(
        (modules[owner].layer, modules[dependency].layer)
        for owner, dependencies in graph.items()
        for dependency in dependencies
    )
    layer_graph = {
        layer: {dependency for dependency in LAYERS if dependency != layer and matrix[layer, dependency]}
        for layer in LAYERS
    }
    module_cycle = cycle(graph)
    if module_cycle:
        issues.append("Module cycle: " + " -> ".join(module_cycle))
    layer_cycle = cycle(layer_graph)
    if layer_cycle:
        issues.append("Layer cycle: " + " -> ".join(layer_cycle))
    return counts, matrix, sites, issues


def print_matrix(counts, matrix, sites):
    print("L2a DSM (row imports column, unique module pairs; ! = upward)")
    print(f"{'layer (modules)':<20}" + "".join(f"{layer:>12}" for layer in LAYERS))
    for owner in LAYERS:
        cells = []
        for dependency in LAYERS:
            count = matrix[owner, dependency]
            cell = f"■({count})" if owner == dependency else str(count)
            if count and RANK[owner] < RANK[dependency]:
                cell += "!"
            cells.append(f"{cell:>12}")
        print(f"{f'{owner} ({counts[owner]})':<20}" + "".join(cells))
    print(f"{sum(counts.values())} implementation modules, {sum(matrix.values())} internal pairs, {sites} import sites")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package-root", type=Path, default=DEFAULT_ROOT)
    args = parser.parse_args(argv)
    counts, matrix, sites, issues = check(args.package_root)
    print_matrix(counts, matrix, sites)
    if issues:
        print("\n".join(issues), file=sys.stderr)
        return 1
    print("PASS: no upward imports, module cycles or layer cycles")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

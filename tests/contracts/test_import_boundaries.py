import ast
from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[2] / "src" / "ortheon"


def imports(path: Path) -> set[str]:
    result: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            result.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, f"Use explicit absolute imports: {path}"
            if node.module is not None:
                result.add(node.module)
    return result


def test_architectural_dependencies_and_acyclic_source_imports() -> None:
    graph = {
        "ortheon." + ".".join(path.relative_to(PACKAGE).with_suffix("").parts): imports(path)
        for path in PACKAGE.rglob("*.py")
        if path.name != "__init__.py"
    }
    for source, dependencies in graph.items():
        for dependency in dependencies:
            if source.startswith("ortheon.core."):
                assert not dependency.startswith(
                    (
                        "ortheon.features",
                        "ortheon.hosts",
                        "ortheon.foundations",
                    )
                ), (source, dependency)
            if source.startswith("ortheon.features.") and "._connectors." not in source:
                assert not dependency.startswith("ortheon.hosts"), (source, dependency)
                assert "._connectors" not in dependency, (source, dependency)
            if source.startswith("ortheon.features.") and dependency.startswith(
                "ortheon.features."
            ):
                assert source.split(".")[2] == dependency.split(".")[2], (source, dependency)

    visited: set[str] = set()

    def visit(module: str, path: tuple[str, ...]) -> None:
        assert module not in path, "Import cycle: " + " -> ".join((*path, module))
        if module not in visited:
            for target in graph[module] & graph.keys():
                visit(target, (*path, module))
            visited.add(module)

    for module in graph:
        visit(module, ())

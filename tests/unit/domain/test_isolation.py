import ast
from pathlib import Path

import atlas.domain

FORBIDDEN = {"fastapi", "sqlalchemy", "atlas.infrastructure", "atlas.api"}


def test_domain_does_not_import_infrastructure_frameworks() -> None:
    for path in Path(atlas.domain.__file__).parent.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            for name in names:
                assert not any(name == f or name.startswith(f + ".") for f in FORBIDDEN), (
                    f"{path.name} imports {name}"
                )

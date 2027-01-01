"""Reads every Python module below a folder, runs none, and prints each name that a
module uses and nothing defines, and each name that two things have.

    python3 -I names.py <folder>

With the standard library alone, so that it needs nothing installed:

- a name read in a function, a class or an annotation, which the module, an import or
  Python itself has to define;
- a class, a function or an import by the name of another, which it would replace;
- a name taken from another module of the folder, by ``from .domain import Card`` or as
  ``_d.Card`` after ``from .. import domain as _d``, which that module has to define.

Of the modules of the project, one that is not there is a fault too, and so is one of
its message types that is not imported as the project's. A folder without message types
is one that protoc has written none for: there theirs are passed over.
"""

import ast
import builtins
import collections
import pathlib
import symtable
import sys

ALWAYS = set(dir(builtins)) | {"__file__", "__name__"}


def bound(source, path):
    """The names that the module defines or imports."""
    top = symtable.symtable(source, str(path), "exec")
    names = {
        s.get_name()
        for s in top.get_symbols()
        if s.is_assigned() or s.is_imported() or s.is_namespace()
    }
    return names | {s.get_name() for t in inner(top) for s in declared_global(t)}


def inner(table):
    """The scopes below ``table``, however deep."""
    for child in table.get_children():
        yield child
        yield from inner(child)


def declared_global(table):
    return [s for s in table.get_symbols() if s.is_declared_global() and s.is_assigned()]


def read(source, path):
    """The names that the module's code reads from its top level."""
    top = symtable.symtable(source, str(path), "exec")
    yield from (s.get_name() for s in top.get_symbols() if s.is_referenced())
    for table in inner(top):
        for symbol in table.get_symbols():
            if symbol.is_referenced() and symbol.is_global():
                yield symbol.get_name()


def annotated(tree):
    """The names in the annotations, which are not run and stand in no scope."""
    for node in ast.walk(tree):
        for part in ("annotation", "returns"):
            for name in ast.walk(getattr(node, part, None) or ast.Pass()):
                if isinstance(name, ast.Name):
                    yield name.id


def names_of(statement):
    """The names that a class, a function or an import gives to what it brings."""
    if isinstance(statement, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
        return [statement.name]
    if isinstance(statement, (ast.Import, ast.ImportFrom)):
        return [alias.asname or alias.name for alias in statement.names]
    return []


def twice(tree):
    """The classes, functions and imports that have one name in one body."""
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef)):
            names = (name for statement in node.body for name in names_of(statement))
            counted = collections.Counter(names)
            yield from (name for name, count in counted.items() if count > 1)


def imported_by_name(node, path):
    """The module that ``importlib.import_module(".domain", __package__)`` imports;
    a path that is made as it runs is ``run.py``'s to find."""
    if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
        return None
    if node.func.attr != "import_module" or len(node.args) != 2:
        return None
    if not isinstance(node.args[0], ast.Constant):
        return None
    dotted = node.args[0].value
    name = dotted.lstrip(".")
    folder = path.parents[len(dotted) - len(name) - 1]
    return folder.joinpath(*name.split(".")).with_suffix(".py")


def taken(tree, path):
    """Each ``(module's path, name)`` taken from another module of the folder."""
    aliases = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and (at := imported_by_name(node.value, path)):
            aliases[node.targets[0].id] = at
        if isinstance(node, ast.Attribute) and (at := imported_by_name(node.value, path)):
            yield at, node.attr
        if not isinstance(node, ast.ImportFrom) or not node.level:
            continue
        folder = path.parents[node.level - 1].joinpath(*(node.module or "").split("."))
        for alias in node.names:
            if folder.is_dir():
                aliases[alias.asname or alias.name] = folder / f"{alias.name}.py"
            else:
                yield folder.with_suffix(".py"), alias.name
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            if node.value.id in aliases:
                yield aliases[node.value.id], node.attr


def missing(tree, path, has_classes):
    """Each module of the project that is imported and is not there."""
    for node in ast.walk(tree):
        found = imported_by_name(node, path)
        if (stray := absolute(node)) is not None:
            yield stray
        if isinstance(node, ast.ImportFrom) and node.level:
            folder = path.parents[node.level - 1].joinpath(*(node.module or "").split("."))
            leaves = [alias.name for alias in node.names]
            parts = [folder / f"{leaf}.py" for leaf in leaves] if folder.is_dir() else []
            for module in parts or [folder.with_suffix(".py")]:
                if not there(module, has_classes):
                    yield module.stem
        elif found and not there(found, has_classes):
            yield found.stem


def absolute(node):
    """The message types that ``node`` imports as if they were installed, but for the
    client's and google's."""
    names = []
    if isinstance(node, ast.Import):
        names = [alias.name for alias in node.names]
    elif isinstance(node, ast.ImportFrom) and not node.level:
        names = [node.module, *(f"{node.module}.{alias.name}" for alias in node.names)]
    elif isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "import_module":
        names = [node.args[0].value] if isinstance(node.args[0], ast.Constant) else []
    for name in names:
        installed = name.startswith((".", "angzarr.", "google."))
        if name.endswith("_pb2") and not installed:
            return name
    return None


def there(module, has_classes):
    if module.stem.endswith("_pb2") and not has_classes:
        return True
    return module.exists() or module.with_suffix("").is_dir()


def wrong(path, defined, has_classes):
    """What is wrong with the module at ``path``, a line for each."""
    try:
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, str(path))
        compile(source, str(path), "exec")
        known = ALWAYS | defined(path)
    except SyntaxError as error:
        return [f"line {error.lineno}: {error.msg}"]
    lines = [f"no such module: {name}" for name in missing(tree, path, has_classes)]
    if path.stem.endswith("_pb2"):
        # protoc's: its names are made as it runs.
        return lines
    lines += [
        f"undefined: {name}"
        for name in {*read(source, path), *annotated(tree)} - known
    ]
    lines += [f"defined twice: {name}" for name in twice(tree)]
    for module, name in set(taken(tree, path)):
        if module.stem.endswith("_pb2"):
            # Its names stand in its stub.
            module = module.with_suffix(".pyi")
        if module.exists() and name not in (defined(module) or {name}):
            lines.append(f"undefined in {module.name}: {name}")
    return sorted(lines)


def main(root):
    found = {}

    def defined(path):
        """The names of the module at ``path``; none of one that is no Python, which
        has a line of its own."""
        if path not in found:
            try:
                found[path] = bound(path.read_text(encoding="utf-8"), path)
            except SyntaxError:
                found[path] = set()
        return found[path]

    has_classes = any(root.rglob("*_pb2.py"))
    lines = [
        f"{path.relative_to(root)}: {line}"
        for path in sorted(root.rglob("*.py"))
        for line in wrong(path, defined, has_classes)
    ]
    print("\n".join(lines))
    return bool(lines)


sys.exit(main(pathlib.Path(sys.argv[1])))

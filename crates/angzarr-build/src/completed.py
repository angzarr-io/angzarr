"""Whether an author's file, with the functions that it lacks composed into it, is his
file and these functions, as Python reads it.

On stdin three texts, each after a line with its length in bytes: the file as it would be
written new, the author's, and the composed one. On stdout `fits`; or `apart` and below it
what his file lacks, a line for each function and each import that they need; or `unread`
if Python does not read his file at all.
"""

import ast
import sys

FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)


def texts():
    for _ in range(3):
        yield sys.stdin.buffer.read(int(sys.stdin.buffer.readline()))


def read(text):
    try:
        compile(text, "file", "exec", dont_inherit=True)
        return ast.parse(text)
    except (SyntaxError, ValueError, RecursionError, MemoryError):
        return None


def class_of(tree, name):
    """The class `name` of the module, if it has one alone."""
    found = [node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == name]
    return found[0] if len(found) == 1 else None


def bound(nodes):
    """The names that `nodes` give where they stand, in an `if` or a `try` too."""
    for node in nodes:
        if isinstance(node, (*FUNCTIONS, ast.ClassDef)):
            yield node.name
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                yield alias.asname or alias.name.split(".")[0]
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            yield node.id
        else:
            yield from bound(ast.iter_child_nodes(node))


def same(one, other):
    return [ast.dump(node) for node in one] == [ast.dump(node) for node in other]


def header(made):
    """All of the class but its body."""
    return [*made.decorator_list, *made.bases, *made.keywords]


def fits(mine, made, name, lacking):
    """Whether `made` is `mine`, the functions `lacking` at the end of its class, and
    imports."""
    old, new = class_of(mine, name), class_of(made, name)
    if old is None or new is None or not same(header(old), header(new)):
        return False
    kept, added = new.body[: len(old.body)], new.body[len(old.body) :]
    if not same(kept, old.body) or not all(isinstance(node, FUNCTIONS) for node in added):
        return False
    # Python keeps the text of a doc as it stands, so what is compared is what is asked.
    asked = [(node.name, ast.dump(node.args)) for node in lacking]
    if [(node.name, ast.dump(node.args)) for node in added] != asked:
        return False
    rest = [node for node in mine.body if node is not old]
    others = iter([node for node in made.body if node is not new])
    for node in others:
        if rest and same([node], rest[:1]):
            rest.pop(0)
        elif not isinstance(node, ast.ImportFrom):
            return False
    return not rest


def needed(fresh, mine, lacking):
    """The imports of `fresh` that `lacking` names and `mine` has not, a line for each."""
    there = set(bound(mine.body))
    names = {node.id for it in lacking for node in ast.walk(it) if isinstance(node, ast.Name)}
    for node in fresh.body:
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if (alias.asname or alias.name) in names - there:
                    one = ast.ImportFrom(node.module, [alias], node.level)
                    yield ast.unparse(one)


def main():
    fresh, mine, made = map(read, texts())
    if mine is None:
        print("unread")
        return
    name = next(
        node.name
        for node in fresh.body
        if isinstance(node, ast.ClassDef) and node.name.startswith("Default")
    )
    own = class_of(mine, name)
    there = set() if own is None else set(bound(own.body))
    wanted = [node for node in class_of(fresh, name).body if isinstance(node, FUNCTIONS)]
    lacking = [node for node in wanted if node.name not in there]
    if made is not None and fits(mine, made, name, lacking):
        print("fits")
        return
    print("apart")
    for node in lacking:
        print(node.name)
    for line in needed(fresh, mine, lacking):
        print(line)


main()

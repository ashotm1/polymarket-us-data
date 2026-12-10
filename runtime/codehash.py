"""A short hash of Python source code that ignores its docstrings and comments: what a build stamps its outputs
with, so a sentence fixed in a docstring does not start a rebuild, while any change to the code does.
"""
import ast
import hashlib


def source_hash(sources: list[str]) -> str:
    """The code parsed, every docstring dropped, the tree dumped (comments are not in the tree), hashed."""
    h = hashlib.sha1()
    for src in sources:
        tree = ast.parse(src)
        for node in ast.walk(tree):
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                body = node.body
                if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant) \
                        and isinstance(body[0].value.value, str):
                    node.body = body[1:] or [ast.Pass()]
        h.update(ast.dump(tree).encode())
    return h.hexdigest()[:16]

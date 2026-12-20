"""Each role's code imports nothing outside the role, and each of its services starts a module it holds."""
import ast
import os
import re

import pytest

from deploy.roles import ROLES, Role
from runtime import ROOT

SERVICES = os.path.join(ROOT, "deploy", "services")
FIRST_PARTY = {n for n in os.listdir(ROOT) if os.path.isdir(os.path.join(ROOT, n)) and not n.startswith(".")
               and any(f.endswith(".py") for f in os.listdir(os.path.join(ROOT, n)))}


def py_files(role: Role) -> list[str]:
    out = []
    for path in role.code:
        for folder, dirs, files in os.walk(os.path.join(ROOT, path)):
            dirs[:] = [d for d in dirs if d != "__pycache__"]
            out += [os.path.join(folder, f) for f in files if f.endswith(".py")]
    return out


@pytest.mark.parametrize("name", sorted(ROLES))
def test_role_imports_stay_inside(name: str) -> None:
    role = ROLES[name]
    assert "deploy" in role.code
    bad = []
    for path in py_files(role):
        with open(path, encoding="utf-8") as f:
            tree = ast.parse(f.read())
        for n in ast.walk(tree):
            names = ([a.name for a in n.names] if isinstance(n, ast.Import) else
                     [n.module] if isinstance(n, ast.ImportFrom) and n.module and n.level == 0 else [])
            bad += [f"{os.path.relpath(path, ROOT)}:{n.lineno} {x}" for x in names
                    if x.split(".")[0] in FIRST_PARTY and x.split(".")[0] not in role.code]
    assert not bad, f"role {name} imports code it does not ship: {bad}"


@pytest.mark.parametrize("name", sorted(ROLES))
def test_services_start_modules_of_the_role(name: str) -> None:
    for service in ROLES[name].services:
        with open(os.path.join(SERVICES, service + ".service"), encoding="utf-8") as f:
            module = re.search(r"^ExecStart=.* -m (\S+)$", f.read(), re.M)
        assert module, f"{service}: no `python -m` in ExecStart"
        parts = module[1].split(".")
        assert parts[0] in ROLES[name].code
        assert os.path.isfile(os.path.join(ROOT, *parts) + ".py") or os.path.isfile(
            os.path.join(ROOT, *parts, "__main__.py")), f"{service}: {module[1]} not found"

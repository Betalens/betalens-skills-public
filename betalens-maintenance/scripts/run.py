"""Run explicit Betalens maintenance tools with the selected component's Python."""
from __future__ import annotations

import argparse
from pathlib import Path
import runpy
import sys


ROOT = Path(__file__).resolve().parent
GROUPS = {
    "db-manager": "db_manager",
    "core": "core",
    "acceptance": "database_acceptance",
    "audit": "workspace_audit",
}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", choices=["manager", *GROUPS])
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    if args.group == "manager":
        from betalens_ops.cli import main as manager_main
        return manager_main(args.arguments)
    directory = ROOT / GROUPS[args.group]
    tools = {p.stem: p for p in directory.glob("*.py") if not p.name.startswith("_") and p.stem != "common"}
    if not args.arguments or args.arguments[0] in {"-h", "--help"}:
        print("Available tools:\n" + "\n".join(sorted(tools)))
        return 0
    tool = args.arguments[0].removesuffix(".py")
    if tool not in tools:
        parser.error(f"Unknown {args.group} tool: {tool}")
    previous = sys.argv
    sys.path.insert(0, str(directory))
    sys.argv = [str(tools[tool]), *args.arguments[1:]]
    try:
        runpy.run_path(str(tools[tool]), run_name="__main__")
    finally:
        sys.argv = previous
        sys.path.remove(str(directory))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

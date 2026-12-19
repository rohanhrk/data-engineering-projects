"""Run a command with a local PostgreSQL cluster alive in the same process tree.

Useful in managed execution environments that isolate networking between commands.
The data directory is retained; this wrapper never resets or deletes an existing DB.
Example: python scripts/with_local_postgres.py -- python source_database/manage.py init-schema
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path, default=Path(".local/postgres"))
    parser.add_argument("--port", type=int, default=55432)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        parser.error("Provide a command after --")
    if command[0] in {"python", "python3"}:
        command[0] = sys.executable
    server = Path(__file__).with_name("local_postgres.py")
    options = ["--base", str(args.base.resolve()), "--port", str(args.port)]
    subprocess.run([sys.executable, str(server), "start", *options], check=True)
    environment = dict(os.environ)
    environment["P2P_DSN_FILE"] = str(args.base.resolve() / "connection.json")
    try:
        result = subprocess.run(command, env=environment, check=False)
    finally:
        subprocess.run([sys.executable, str(server), "stop", *options], check=False)
    raise SystemExit(result.returncode)


if __name__ == "__main__":
    main()

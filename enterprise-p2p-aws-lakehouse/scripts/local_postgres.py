"""Start/stop an isolated, password-protected PostgreSQL17 for this learning project.

Uses installed PostgreSQL tools or the optional pinned celerp-postgres binary wheel.
No system service, administrator access, cloud account, or Docker is required.
Local credentials are generated and excluded from version control and deliverables.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import subprocess
from pathlib import Path

import psycopg
from psycopg.conninfo import make_conninfo


def executable(name: str) -> str:
    configured = os.environ.get("P2P_PG_BIN")
    if configured:
        candidate = Path(configured) / (name + (".exe" if os.name == "nt" else ""))
        if not candidate.is_file():
            raise ValueError(f"PostgreSQL executable not found: {candidate}")
        return str(candidate)
    try:
        from celerp_postgres import tool

        return str(tool(name))
    except ImportError:
        found = shutil.which(name)
        if found:
            return found
    raise ValueError("Install PostgreSQL17 or pip install -r requirements-local-postgres.txt")


def run(command: list[str], *, allow_failure: bool = False) -> subprocess.CompletedProcess:
    return subprocess.run(command, text=True, capture_output=True, check=not allow_failure)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["start", "stop", "status"])
    parser.add_argument("--base", type=Path, default=Path(".local/postgres"))
    parser.add_argument("--port", type=int, default=55432)
    args = parser.parse_args()
    base = args.base.resolve()
    data_dir = base / "data"
    connection_file = base / "connection.json"
    pg_ctl = executable("pg_ctl")
    if args.action in {"stop", "status"}:
        command = [pg_ctl, "-D", str(data_dir)]
        command += ["-m", "fast", "-w", "stop"] if args.action == "stop" else ["status"]
        result = run(command, allow_failure=True)
        print(result.stdout.strip() or result.stderr.strip())
        raise SystemExit(result.returncode if args.action == "status" else 0)

    version = run([executable("postgres"), "--version"]).stdout.strip()
    if " 17." not in version:
        raise ValueError(f"This phase targets PostgreSQL17; detected {version}")
    base.mkdir(parents=True, exist_ok=True)
    if os.name != "nt":
        base.chmod(0o700)
    if not (data_dir / "PG_VERSION").exists():
        if data_dir.exists() and any(data_dir.iterdir()):
            raise ValueError("Refusing to initialize a nonempty PostgreSQL data directory.")
        password = secrets.token_urlsafe(32)
        password_file = base / "init-password.txt"
        password_file.write_text(password + "\n", encoding="utf-8")
        if os.name != "nt":
            password_file.chmod(0o600)
        try:
            run(
                [
                    executable("initdb"),
                    "-D",
                    str(data_dir),
                    "-U",
                    "p2p_owner",
                    "--auth-local=scram-sha-256",
                    "--auth-host=scram-sha-256",
                    "--encoding=UTF8",
                    "--locale-provider=libc",
                    "--locale=C",
                    f"--pwfile={password_file}",
                ]
            )
        finally:
            password_file.unlink(missing_ok=True)
        dsn = make_conninfo(
            host="127.0.0.1",
            port=args.port,
            user="p2p_owner",
            password=password,
            dbname="p2p_phase2",
            connect_timeout=10,
        )
        connection_file.write_text(json.dumps({"dsn": dsn, "port": args.port}) + "\n")
        if os.name != "nt":
            connection_file.chmod(0o600)
    if not connection_file.is_file():
        raise ValueError(
            "Existing database lacks its connection file; no credentials were changed."
        )
    details = json.loads(connection_file.read_text())
    if details["port"] != args.port:
        raise ValueError("Use the same --port that initialized this local cluster.")
    status = run([pg_ctl, "-D", str(data_dir), "status"], allow_failure=True)
    if status.returncode:
        options = f"-c listen_addresses=127.0.0.1 -c port={args.port} -c timezone=UTC"
        # Use authenticated loopback TCP only; some managed workspaces disallow sockets.
        if os.name != "nt":
            options += " -c unix_socket_directories=''"
        run(
            [
                pg_ctl,
                "-D",
                str(data_dir),
                "-w",
                "-o",
                options,
                "-l",
                str(base / "server.log"),
                "start",
            ]
        )
    with psycopg.connect(make_conninfo(details["dsn"], dbname="postgres"), autocommit=True) as conn:
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname='p2p_phase2'").fetchone():
            conn.execute("CREATE DATABASE p2p_phase2")
    print(f"{version}; local database p2p_phase2 ready on 127.0.0.1:{args.port}.")
    print(f"Private connection file: {connection_file}")
    print("Stop with: python scripts/local_postgres.py stop")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as exc:
        raise SystemExit(f"PostgreSQL command failed: {exc.stderr.strip()}") from None
    except (ValueError, psycopg.Error) as exc:
        raise SystemExit(str(exc)) from None

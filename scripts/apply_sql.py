"""Run a SQL file on a Databricks SQL warehouse for one environment.

The SQL files are written for dev. For another environment the catalog name, the job and pipeline
name suffix and the landing path are substituted before running.

Usage:
    python scripts/apply_sql.py <env> <warehouse_id> <file.sql> [<file.sql> ...]
"""

import json
import subprocess
import sys


def render(sql: str, env: str) -> str:
    if env == "dev":
        return sql
    return (
        sql.replace("insurance_dev", f"insurance_{env}")
        .replace("-dev'", f"-{env}'")
        .replace("/landing'", f"/landing_{env}'")
    )


def statements(sql: str) -> list[str]:
    out = []
    for chunk in sql.split(";\n"):
        lines = [ln for ln in chunk.strip().splitlines() if not ln.startswith("--")]
        if lines:
            out.append("\n".join(lines).rstrip(";"))
    return out


def run(statement: str, warehouse_id: str) -> None:
    body = json.dumps(
        {"warehouse_id": warehouse_id, "statement": statement, "wait_timeout": "50s"}
    )
    res = subprocess.run(
        ["databricks", "api", "post", "/api/2.0/sql/statements", "--json", body],
        capture_output=True,
        text=True,
        check=True,
    )
    status = json.loads(res.stdout)["status"]
    if status["state"] != "SUCCEEDED":
        message = status.get("error", {}).get("message", "")
        if "TABLE_DOES_NOT_EXIST" in message or "TABLE_OR_VIEW_NOT_FOUND" in message:
            print(f"skipped (object does not exist yet): {statement[:70]!r}")
            return
        raise SystemExit(f"FAILED: {statement[:80]!r}\n{message}")


def main() -> None:
    env, warehouse_id, *files = sys.argv[1:]
    for path in files:
        stmts = statements(render(open(path).read(), env))
        for s in stmts:
            run(s, warehouse_id)
        print(f"{path}: {len(stmts)} statements ran for {env}")


if __name__ == "__main__":
    main()

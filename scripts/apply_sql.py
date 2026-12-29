"""Run a SQL file on a Databricks SQL warehouse for one environment.

The SQL files are written for dev. For another environment the catalog name, the job and pipeline
name suffix and the landing path are substituted before running.

Usage:
    python scripts/apply_sql.py <env> <warehouse_id> <file.sql> [<file.sql> ...]
"""

import json
import re
import subprocess
import sys
import time

POLL_SECONDS = 5
MAX_WAIT_SECONDS = 600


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
        lines = [ln for ln in chunk.strip().splitlines() if not ln.lstrip().startswith("--")]
        if lines:
            out.append("\n".join(lines).rstrip(";"))
    return out


def _cli(args: list[str]) -> dict:
    res = subprocess.run(["databricks", "api", *args], capture_output=True, text=True)
    if res.returncode != 0:
        raise SystemExit(f"databricks CLI failed ({res.returncode}): {res.stderr.strip()}")
    return json.loads(res.stdout)


def run(statement: str, warehouse_id: str, max_wait: int = MAX_WAIT_SECONDS) -> None:
    body = json.dumps(
        {"warehouse_id": warehouse_id, "statement": statement, "wait_timeout": "50s"}
    )
    result = _cli(["post", "/api/2.0/sql/statements", "--json", body])
    waited = 0
    while result["status"]["state"] in ("PENDING", "RUNNING"):
        if waited >= max_wait:
            raise SystemExit(f"TIMED OUT after {max_wait}s: {statement[:80]!r}")
        time.sleep(POLL_SECONDS)
        waited += POLL_SECONDS
        result = _cli(["get", f"/api/2.0/sql/statements/{result['statement_id']}"])
    status = result["status"]
    if status["state"] != "SUCCEEDED":
        message = status.get("error", {}).get("message", "")
        if "TABLE_DOES_NOT_EXIST" in message or "TABLE_OR_VIEW_NOT_FOUND" in message:
            print(f"skipped (object does not exist yet): {statement[:70]!r}")
            return
        raise SystemExit(f"FAILED: {statement[:80]!r}\n{message}")


def main() -> None:
    if len(sys.argv) < 4:
        raise SystemExit(__doc__)
    env, warehouse_id, *files = sys.argv[1:]
    if not re.fullmatch(r"[a-z][a-z0-9_]*", env):
        raise SystemExit(f"invalid environment name {env!r}: use lowercase letters, digits, _")
    for path in files:
        stmts = statements(render(open(path).read(), env))
        for s in stmts:
            run(s, warehouse_id)
        print(f"{path}: {len(stmts)} statements ran for {env}")


if __name__ == "__main__":
    main()

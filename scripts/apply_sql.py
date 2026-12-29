"""Run a SQL file on a Databricks SQL warehouse for one environment.

The SQL files are written for dev. For another environment the catalog name, the job and pipeline
name suffix and the landing path are substituted before running.

Usage:
    python scripts/apply_sql.py <env> <warehouse_id> <file.sql> [<file.sql> ...]
"""

import json
import os
import re
import subprocess
import sys
import time

POLL_SECONDS = 5
MAX_WAIT_SECONDS = 600


BUCKET_PLACEHOLDER = "<landing-bucket>"
BUCKET_PATTERN = r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"


def render(sql: str, env: str, landing_bucket: str | None = None) -> str:
    if landing_bucket is not None:
        sql = sql.replace(BUCKET_PLACEHOLDER, landing_bucket)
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


def _take_landing_bucket(argv: list[str]) -> tuple[list[str], str | None]:
    """Remove --landing-bucket NAME from argv. The flag wins over LANDING_BUCKET."""
    args = list(argv)
    bucket = None
    if "--landing-bucket" in args:
        i = args.index("--landing-bucket")
        if i + 1 >= len(args):
            raise SystemExit(__doc__)
        bucket = args[i + 1]
        del args[i : i + 2]
    else:
        bucket = os.environ.get("LANDING_BUCKET") or None
    if bucket is not None and not re.fullmatch(BUCKET_PATTERN, bucket):
        raise SystemExit(f"invalid bucket name {bucket!r}: use the S3 bucket name only, no s3://")
    return args, bucket


def main() -> None:
    argv, landing_bucket = _take_landing_bucket(sys.argv[1:])
    if len(argv) < 3:
        raise SystemExit(__doc__)
    env, warehouse_id, *files = argv
    if not re.fullmatch(r"[a-z][a-z0-9_]*", env):
        raise SystemExit(f"invalid environment name {env!r}: use lowercase letters, digits, _")
    for path in files:
        text = render(open(path).read(), env, landing_bucket)
        if BUCKET_PLACEHOLDER in text:
            raise SystemExit(
                f"{path} needs a bucket: pass --landing-bucket <name_prefix>-ins-lake-landing "
                "(Terraform output landing_bucket), or use setup/02_landing_managed_volume.sql "
                "for a workspace without AWS"
            )
        stmts = statements(text)
        for s in stmts:
            run(s, warehouse_id)
        print(f"{path}: {len(stmts)} statements ran for {env}")


if __name__ == "__main__":
    main()

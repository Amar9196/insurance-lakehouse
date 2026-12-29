"""Shape tests for the GitHub Actions workflows. They parse the YAML; nothing is executed."""
from pathlib import Path

import pytest
import yaml

WF = Path(__file__).resolve().parents[1] / ".github" / "workflows"


def load(name):
    return yaml.safe_load((WF / name).read_text())


def triggers(wf):
    return wf.get("on", wf.get(True))  # PyYAML parses the key `on` as boolean True


def run_lines(job):
    return [s.get("run", "") for s in job["steps"]]


@pytest.mark.parametrize("name", ["ci.yml", "deploy.yml", "deploy-prod.yml", "acceptance.yml"])
def test_workflow_parses_with_jobs(name):
    wf = load(name)
    assert wf["name"] and wf["jobs"]
    for job in wf["jobs"].values():
        assert job["runs-on"] and job["steps"]


def test_ci_triggers_and_jobs():
    wf = load("ci.yml")
    t = triggers(wf)
    assert "pull_request" in t and t["push"]["branches"] == ["main"]
    assert set(wf["jobs"]) == {"python", "terraform", "bundle"}


def test_ci_python_job_runs_lint_tests_with_java():
    steps = load("ci.yml")["jobs"]["python"]["steps"]
    runs = [s.get("run") for s in steps]
    assert 'pip install -e ".[dev]"' in runs
    assert "ruff check ." in runs
    assert any(r and r.startswith("pytest") for r in runs)
    java = [s for s in steps if s.get("uses", "").startswith("actions/setup-java")]
    assert java and java[0]["with"]["java-version"] == "17"
    install = runs.index('pip install -e ".[dev]"')
    assert steps.index(java[0]) < install


def test_ci_terraform_job_validates():
    job = load("ci.yml")["jobs"]["terraform"]
    assert job["defaults"]["run"]["working-directory"] == "infra/terraform"
    runs = run_lines(job)
    assert any("fmt -check" in r for r in runs)
    assert "terraform init -backend=false" in runs
    assert "terraform validate" in runs


def test_ci_bundle_job_is_gated_on_databricks_host():
    job = load("ci.yml")["jobs"]["bundle"]
    assert "vars.DATABRICKS_HOST != ''" in job["if"]
    assert "databricks bundle validate -t dev" in run_lines(job)


def test_deploy_dev_is_gated_and_uses_dev_environment():
    wf = load("deploy.yml")
    t = triggers(wf)
    assert t["push"]["branches"] == ["main"] and "workflow_dispatch" in t
    job = wf["jobs"]["deploy"]
    assert "vars.DATABRICKS_HOST != ''" in job["if"]
    assert "vars.DATABRICKS_DEPLOY == 'true'" in job["if"]
    assert job["environment"] == "dev"
    assert "databricks bundle deploy -t dev" in run_lines(job)
    deploy_step = next(s for s in job["steps"] if "bundle deploy" in s.get("run", ""))
    assert deploy_step["env"]["DATABRICKS_AUTH_TYPE"] == "oauth-m2m"


def test_deploy_prod_is_manual_only():
    assert set(triggers(load("deploy-prod.yml"))) == {"workflow_dispatch"}


def test_deploy_prod_require_main_guard():
    job = load("deploy-prod.yml")["jobs"]["require-main"]
    guard = next(s for s in job["steps"] if "exit 1" in s.get("run", ""))
    assert "github.ref != 'refs/heads/main'" in guard["if"]


def test_deploy_prod_depends_on_guard_and_is_gated():
    job = load("deploy-prod.yml")["jobs"]["deploy"]
    needs = job["needs"]
    assert "require-main" in ([needs] if isinstance(needs, str) else needs)
    assert job["environment"] == "prod"
    assert "vars.DATABRICKS_HOST != ''" in job["if"]
    assert "vars.DATABRICKS_DEPLOY_PROD == 'true'" in job["if"]


def test_deploy_prod_validates_before_deploying():
    runs = run_lines(load("deploy-prod.yml")["jobs"]["deploy"])
    validate = runs.index("databricks bundle validate -t prod")
    deploy = runs.index("databricks bundle deploy -t prod")
    assert validate < deploy



def test_acceptance_is_manual_only_and_gated():
    wf = load("acceptance.yml")
    assert set(triggers(wf)) == {"workflow_dispatch"}
    job = wf["jobs"]["acceptance"]
    assert "vars.DATABRICKS_HOST != ''" in job["if"]
    assert "vars.DATABRICKS_ACCEPTANCE == 'true'" in job["if"]
    assert job["environment"] == "dev"


def test_acceptance_runs_the_marked_suite_with_oauth_m2m():
    job = load("acceptance.yml")["jobs"]["acceptance"]
    assert 'pip install -e ".[acceptance,dev]"' in run_lines(job)
    step = next(s for s in job["steps"] if s.get("run", "").startswith("pytest"))
    assert step["run"] == "pytest tests/acceptance -m acceptance -rs"
    assert step["env"]["DATABRICKS_AUTH_TYPE"] == "oauth-m2m"
    assert "secrets.DATABRICKS_CLIENT_SECRET" in step["env"]["DATABRICKS_CLIENT_SECRET"]


def test_no_workflow_uses_a_moving_setup_cli_ref():
    for path in WF.glob("*.yml"):
        text = path.read_text()
        assert "setup-cli@main" not in text, path.name


def test_every_setup_cli_ref_is_a_commit_sha():
    import re

    for path in WF.glob("*.yml"):
        for ref in re.findall(r"databricks/setup-cli@(\S+)", path.read_text()):
            assert re.fullmatch(r"[0-9a-f]{40}", ref), (path.name, ref)


@pytest.mark.parametrize("name", ["ci.yml", "deploy.yml", "deploy-prod.yml", "acceptance.yml"])
def test_workflows_have_read_only_contents_permission(name):
    assert load(name)["permissions"] == {"contents": "read"}


@pytest.mark.parametrize("name", ["deploy.yml", "deploy-prod.yml"])
def test_deploy_workflows_serialise_with_a_concurrency_group(name):
    conc = load(name)["concurrency"]
    assert conc["group"] and conc["cancel-in-progress"] is False


def test_deploy_prod_fails_without_alert_email():
    steps = load("deploy-prod.yml")["jobs"]["deploy"]["steps"]
    guard = next(s for s in steps if "ALERT_EMAIL" in s.get("run", ""))
    assert "exit 1" in guard["run"]
    assert "secrets.ALERT_EMAIL" in guard["env"]["ALERT_EMAIL"]
    validate = next(i for i, s in enumerate(steps) if "bundle validate" in s.get("run", ""))
    assert steps.index(guard) < validate


def test_ci_bundle_job_also_validates_prod():
    assert "databricks bundle validate -t prod" in run_lines(load("ci.yml")["jobs"]["bundle"])

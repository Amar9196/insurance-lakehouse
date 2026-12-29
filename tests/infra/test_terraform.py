"""Terraform checks.

Static checks always run. `terraform validate` and `fmt -check` run only when the terraform
binary is installed (CI installs it). `terraform plan` is not run here: it needs AWS credentials
and provider downloads, so it stays a manual step (see docs/TESTING.md).
"""
import re
import shutil
import subprocess
from pathlib import Path

import pytest

TF = Path(__file__).resolve().parents[2] / "infra" / "terraform"
needs_terraform = pytest.mark.skipif(
    shutil.which("terraform") is None, reason="no terraform binary"
)


def declared():
    return set(re.findall(r'^variable "(\w+)"', (TF / "variables.tf").read_text(), re.M))


def test_variables_used_in_main_are_declared():
    used = set(re.findall(r"\bvar\.(\w+)", (TF / "main.tf").read_text()))
    assert used and used <= declared(), used - declared()


def test_example_tfvars_sets_only_declared_variables():
    text = (TF / "example.tfvars").read_text()
    names = set(re.findall(r"^(\w+)\s*=", text, re.M))
    assert names and names <= declared()


def test_required_variables_have_example_values():
    text = (TF / "variables.tf").read_text()
    blocks = re.findall(r'variable "(\w+)" \{(.*?)\n\}', text, re.S)
    required = {n for n, body in blocks if "default" not in body}
    example = set(re.findall(r"^(\w+)\s*=", (TF / "example.tfvars").read_text(), re.M))
    assert required <= example


@needs_terraform
def test_terraform_fmt_check():
    res = subprocess.run(
        ["terraform", "fmt", "-check", "-recursive"], cwd=TF, capture_output=True, text=True
    )
    assert res.returncode == 0, res.stdout + res.stderr


@needs_terraform
def test_terraform_validate():
    init = subprocess.run(
        ["terraform", "init", "-backend=false", "-input=false"],
        cwd=TF, capture_output=True, text=True,
    )
    assert init.returncode == 0, init.stdout + init.stderr
    res = subprocess.run(["terraform", "validate"], cwd=TF, capture_output=True, text=True)
    assert res.returncode == 0, res.stdout + res.stderr

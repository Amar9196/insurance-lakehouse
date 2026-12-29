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
    # Check only files tracked in git, so a developer's local terraform.tfvars (gitignored)
    # cannot fail the test.
    tracked = subprocess.run(
        ["git", "ls-files", "*.tf", "*.tfvars"], cwd=TF, capture_output=True, text=True,
        check=True,
    ).stdout.split()
    assert tracked, "no tracked terraform files found"
    res = subprocess.run(
        ["terraform", "fmt", "-check", *tracked], cwd=TF, capture_output=True, text=True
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


def test_kinesis_streams_are_kms_encrypted():
    main = (TF / "main.tf").read_text()
    block = main[main.index('resource "aws_kinesis_stream"'):]
    block = block[: block.index("\n}")]
    assert 'encryption_type  = "KMS"' in block
    assert 'kms_key_id       = "alias/aws/kinesis"' in block


def test_landing_expiry_is_a_variable_defaulting_to_14():
    assert "days = var.landing_expiration_days" in (TF / "main.tf").read_text()
    body = re.search(
        r'variable "landing_expiration_days" \{(.*?)\n\}', (TF / "variables.tf").read_text(), re.S
    ).group(1)
    assert re.search(r"default\s*=\s*14\b", body)


def test_kinesis_policy_scopes_actions_to_what_they_support():
    main = (TF / "main.tf").read_text()
    policy = main[main.index('data "aws_iam_policy_document" "kinesis_access"'):]
    policy = policy[: policy.index('resource "aws_iam_role_policy"')]
    statements = re.findall(r"statement \{(.*?)\n  \}", policy, re.S)
    by_action = {}
    for body in statements:
        actions = re.findall(r'"(kinesis:\w+)"', body)
        resources = re.search(r"resources\s*=\s*(.*)", body).group(1)
        for action in actions:
            by_action[action] = resources
    assert by_action["kinesis:ListStreams"].strip() == '["*"]'
    assert "/consumer/*" in by_action["kinesis:SubscribeToShard"]
    assert "s.arn]" in by_action["kinesis:GetRecords"]

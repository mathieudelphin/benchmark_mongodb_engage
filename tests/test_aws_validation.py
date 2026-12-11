"""Offline validation tests for secrets hygiene, shell scripts, Docker Compose, Terraform, and docs."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path


_SKIP_DIRS = {".venv", ".local_mongo", ".terraform", "__pycache__", ".git", "tests"}

_SECRET_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("AWS Access Key ID", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("Private Key Block", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")),
    (
        "Hardcoded MongoDB Credentials",
        re.compile(r"mongodb(?:\+srv)?://(?!<|\$\{|\*\*\*)[^:\s\"'`<>]+:[^@\s\"'`<>]+@"),
    ),
]


def _run_cmd(args: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        args,
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=False,
    )


class TestDocsAndSecretsHygiene:
    """Verify required markdown deliverables exist and zero secrets are hardcoded in `demo/`."""

    def test_required_docs_present_and_non_empty(self, demo_dir: Path) -> None:
        critique_file = demo_dir / "CRITIQUE_AND_DESIGN.md"
        runbook_file = demo_dir / "aws" / "AWS_RUNBOOK.md"

        assert critique_file.is_file()
        critique_text = critique_file.read_text(encoding="utf-8")
        assert len(critique_text.strip()) > 1_000
        for token in ("Sushant", "Mark Lough", "Nime", "Philip", "DynamoDB", "ClickHouse"):
            assert token in critique_text, f"Missing {token!r} in CRITIQUE_AND_DESIGN.md"

        assert runbook_file.is_file()
        runbook_text = runbook_file.read_text(encoding="utf-8")
        assert len(runbook_text.strip()) > 1_000
        for token in (
            "Real-Time Performance Panel",
            "5,000",
            "eu-west-1",
            "MONGODB_URI",
            "1. Overview & Seeder",
            "Seed 250k (Full Scale)",
            "Drop & Reseed 250k",
            "3. 5,000 w/s Burst & SLA Lab",
            "Cleanup Burst Docs",
        ):
            assert token in runbook_text, f"Missing {token!r} in AWS_RUNBOOK.md"

    def test_zero_hardcoded_secrets_or_wildcard_ingress(self, demo_dir: Path) -> None:
        for path in demo_dir.rglob("*"):
            if not path.is_file():
                continue
            if any(part in _SKIP_DIRS for part in path.parts):
                continue
            if path.name == ".env":
                continue
            try:
                content = path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue

            for label, pattern in _SECRET_PATTERNS:
                match = pattern.search(content)
                assert match is None, f"Found {label} in {path}: {match.group(0)!r}"

            if path.suffix == ".tf":
                if path.name == "variables.tf":
                    assert 'default     = "0.0.0.0/0"' not in content
                    assert "var.allowed_cidr" in content
                if path.name == "main.tf":
                    for block in re.findall(r"ingress\s*\{[^}]*\}", content, flags=re.DOTALL):
                        assert "0.0.0.0/0" not in block, f"Wildcard ingress found in {path}: {block}"


class TestOfflineAwsAndContainerValidation:
    """Verify shell scripts, Docker Compose, Terraform, and launch/teardown dry-runs offline."""

    def test_shell_scripts_syntax(self, demo_dir: Path) -> None:
        scripts = [
            demo_dir / "aws" / "launch.sh",
            demo_dir / "aws" / "teardown.sh",
            demo_dir / "aws" / "user_data.sh",
            demo_dir / "scripts" / "local_mongo.sh",
        ]
        for script in scripts:
            assert script.is_file(), f"Missing script: {script}"
        proc = _run_cmd(["bash", "-n", *[str(s) for s in scripts]], cwd=demo_dir)
        assert proc.returncode == 0, f"bash -n failed: {proc.stderr}"

    def test_docker_compose_configs(self, demo_dir: Path) -> None:
        for compose_name in ("docker-compose.yml", "docker-compose.aws.yml"):
            compose_path = demo_dir / compose_name
            assert compose_path.is_file(), f"Missing {compose_path}"
            proc = _run_cmd(["docker", "compose", "-f", str(compose_path), "config", "-q"], cwd=demo_dir)
            assert proc.returncode == 0, f"{compose_name} config failed: {proc.stderr}"

    def test_terraform_fmt_init_and_validate(self, demo_dir: Path) -> None:
        tf_dir = demo_dir / "aws" / "terraform"
        assert tf_dir.is_dir()

        fmt_proc = _run_cmd(["terraform", f"-chdir={tf_dir}", "fmt", "-check", "-recursive"], cwd=demo_dir)
        assert fmt_proc.returncode == 0, f"terraform fmt failed: {fmt_proc.stdout}\n{fmt_proc.stderr}"

        init_proc = _run_cmd(
            ["terraform", f"-chdir={tf_dir}", "init", "-backend=false", "-input=false"],
            cwd=demo_dir,
        )
        assert init_proc.returncode == 0, f"terraform init failed: {init_proc.stderr}"

        val_proc = _run_cmd(["terraform", f"-chdir={tf_dir}", "validate"], cwd=demo_dir)
        assert val_proc.returncode == 0, f"terraform validate failed: {val_proc.stdout}\n{val_proc.stderr}"

    def test_launch_and_teardown_dry_run(self, demo_dir: Path) -> None:
        launch_proc = _run_cmd(["bash", str(demo_dir / "aws" / "launch.sh"), "--dry-run"], cwd=demo_dir)
        assert launch_proc.returncode == 0, f"launch.sh --dry-run failed: {launch_proc.stdout}\n{launch_proc.stderr}"

        teardown_proc = _run_cmd(["bash", str(demo_dir / "aws" / "teardown.sh"), "--dry-run"], cwd=demo_dir)
        assert teardown_proc.returncode == 0, (
            f"teardown.sh --dry-run failed: {teardown_proc.stdout}\n{teardown_proc.stderr}"
        )

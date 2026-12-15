"""Unit tests validating Terraform formatting, modules, and environment configuration."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


def _find_terraform() -> str | None:
    on_path = shutil.which("terraform")
    if on_path:
        return on_path
    if sys.platform == "win32":
        candidate = Path(os.environ.get("LOCALAPPDATA", "")) / "Programs" / "terraform" / "terraform.exe"
        if candidate.exists():
            return str(candidate)
    return None


@pytest.mark.unit
def test_terraform_modules_environments_and_fmt_check() -> None:
    for mod in (
        "resource_group",
        "storage_adls",
        "key_vault",
        "data_factory",
        "databricks",
        "monitoring",
        "snowflake",
    ):
        assert (Path("terraform/modules") / mod / "main.tf").exists()

    for env in ("dev", "test", "prod"):
        assert (Path("terraform/environments") / env / "main.tf").exists()
        assert (Path("terraform/environments") / env / "variables.tf").exists()
        assert (Path("terraform/environments") / env / "outputs.tf").exists()

    tf_bin = _find_terraform()
    if tf_bin is None:
        pytest.skip("terraform binary not installed in environment")

    fmt_proc = subprocess.run(
        [tf_bin, "fmt", "-check", "-recursive", "terraform"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert fmt_proc.returncode == 0, f"terraform fmt check failed:\n{fmt_proc.stdout}\n{fmt_proc.stderr}"

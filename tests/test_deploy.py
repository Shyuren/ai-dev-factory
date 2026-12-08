"""安装器集成测试：模拟 Python/pip，不安装依赖或改动系统服务。"""

import json
import os
from pathlib import Path
import shutil
import stat
import subprocess

import pytest


ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def installation(tmp_path):
    project = tmp_path / "project with spaces"
    (project / "deploy").mkdir(parents=True)
    for name in ("requirements.txt", ".env.example"):
        shutil.copyfile(ROOT / name, project / name)
    shutil.copyfile(ROOT / "deploy/install.sh", project / "deploy/install.sh")
    interpreter = tmp_path / "fake-python"
    interpreter.write_text('''#!/usr/bin/env python3
import json
import os
from pathlib import Path
import shutil
import sys
args = sys.argv[1:]
with open(os.environ["FACTORY_INSTALL_TEST_LOG"], "a") as stream:
    stream.write(json.dumps(args) + "\\n")
if args[:2] == ["-m", "venv"]:
    executable = Path(args[2]) / "bin" / "python"
    executable.parent.mkdir(parents=True)
    shutil.copyfile(__file__, executable)
    executable.chmod(0o755)
elif args[:1] == ["-c"]:
    sys.exit(int(os.environ.get("FACTORY_INSTALL_TEST_OLD_VERSION", "0")))
elif args[:3] == ["-m", "pip", "install"]:
    sys.exit(int(os.environ.get("FACTORY_INSTALL_TEST_PIP_FAIL", "0")))
elif args == ["--version"]:
    print("Python 3.10.99 (test double)")
''')
    interpreter.chmod(0o755)
    log = tmp_path / "commands.jsonl"
    env = {**os.environ, "PYTHON_BIN": str(interpreter), "FACTORY_INSTALL_TEST_LOG": str(log)}
    return project, env, log


def run_install(installation, **overrides):
    project, env, _ = installation
    return subprocess.run(
        ["bash", str(project / "deploy/install.sh")],
        cwd=project.parent, env={**env, **overrides}, text=True, capture_output=True,
        timeout=10,
    )


def test_installer_from_other_directory_installs_joint_dependencies_and_env(installation):
    project, _, log = installation
    result = run_install(installation)
    assert result.returncode == 0, result.stderr
    commands = [json.loads(line) for line in log.read_text().splitlines()]
    assert ["-m", "venv", str(project / ".venv")] in commands
    assert ["-m", "pip", "install", "-r", str(project / "requirements.txt"), "litellm[proxy]"] in commands
    assert ["-m", "pip", "check"] in commands
    assert (project / ".env").read_bytes() == (project / ".env.example").read_bytes()
    assert stat.S_IMODE((project / ".env").stat().st_mode) == 0o600
    assert "systemctl enable --now" in result.stdout
    assert "填写" in result.stdout


def test_rerun_preserves_existing_credentials_and_venv(installation):
    project, _, log = installation
    assert run_install(installation).returncode == 0
    fake_configuration = "ASTRA_A_KEY=installer-test-placeholder\nCUSTOM_SETTING=keep-this\n"
    (project / ".env").write_text(fake_configuration)
    result = run_install(installation)
    assert result.returncode == 0, result.stderr
    assert (project / ".env").read_text() == fake_configuration
    assert "installer-test-placeholder" not in result.stdout + result.stderr
    commands = [json.loads(line) for line in log.read_text().splitlines()]
    assert sum(args[:2] == ["-m", "venv"] for args in commands) == 1


def test_old_python_is_rejected_before_environment_creation(installation):
    project, _, _ = installation
    result = run_install(installation, FACTORY_INSTALL_TEST_OLD_VERSION="1")
    assert result.returncode != 0
    assert "3.10" in result.stderr
    assert not (project / ".venv").exists()
    assert not (project / ".env").exists()


def test_failed_installation_does_not_claim_success_or_copy_env(installation):
    project, _, _ = installation
    result = run_install(installation, FACTORY_INSTALL_TEST_PIP_FAIL="1")
    assert result.returncode != 0
    assert "初始化完成" not in result.stdout
    assert not (project / ".env").exists()


def test_symlink_env_is_not_followed_or_modified(installation):
    project, _, _ = installation
    external = project.parent / "external.env"
    external.write_text("external-test-data")
    (project / ".env").symlink_to(external)
    result = run_install(installation)
    assert result.returncode != 0
    assert "符号链接" in result.stderr
    assert external.read_text() == "external-test-data"


def test_incomplete_existing_venv_is_preserved_and_reported(installation):
    project, _, _ = installation
    (project / ".venv").mkdir()
    marker = project / ".venv" / "keep"
    marker.write_text("existing files")
    result = run_install(installation)
    assert result.returncode != 0 and ".venv 不完整" in result.stderr
    assert marker.read_text() == "existing files"

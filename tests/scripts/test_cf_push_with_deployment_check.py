import os
import subprocess
from pathlib import Path

SCRIPT = (
    Path(__file__).resolve().parents[2]
    / "bin"
    / "cf_push_with_deployment_check.sh"
)

FAKE_CF = """#!/bin/bash
set -euo pipefail

if [[ "$1" == "app" && "$3" == "--guid" ]]; then
  echo "app-guid"
elif [[ "$1" == "curl" ]]; then
  count=0
  if [[ -f "$CF_CURL_COUNT_FILE" ]]; then
    count=$(cat "$CF_CURL_COUNT_FILE")
  fi
  count=$((count + 1))
  echo "$count" > "$CF_CURL_COUNT_FILE"

  IFS=, read -r -a statuses <<< "$DEPLOYMENTS_STATUS_SEQUENCE"
  status_index=$((count - 1))
  if [[ "$status_index" -ge "${#statuses[@]}" ]]; then
    status_index=$((${#statuses[@]} - 1))
  fi
  printf '{"resources":[{"status":"%s"}]}\\n' "${statuses[$status_index]}"
else
  echo "Unexpected cf command: $*" >&2
  exit 2
fi
"""

FAKE_SLEEP = """#!/bin/bash
exit 0
"""

FAKE_PUSH = """#!/bin/bash
echo "$PUSH_MESSAGE" >&2
exit "$PUSH_EXIT_CODE"
"""


def _write_executable(path, contents):
    path.write_text(contents)
    path.chmod(0o755)


def _run(tmp_path, *, push_message, push_exit_code, deployments):
    cf_bin = tmp_path / "cf-bin"
    cf_bin.mkdir()
    _write_executable(cf_bin / "cf", FAKE_CF)
    _write_executable(cf_bin / "sleep", FAKE_SLEEP)

    fake_push = tmp_path / "fake_push.sh"
    _write_executable(fake_push, FAKE_PUSH)

    env = {
        **os.environ,
        "PATH": f"{cf_bin}:{os.environ['PATH']}",
        "PUSH_MESSAGE": push_message,
        "PUSH_EXIT_CODE": str(push_exit_code),
        "DEPLOYMENTS_STATUS_SEQUENCE": ",".join(
            deployment.get("status", "") for deployment in deployments
        ),
        "CF_CURL_COUNT_FILE": str(tmp_path / "cf-curl-count"),
    }
    return subprocess.run(
        [str(SCRIPT), "datagov-harvest-validator", str(fake_push)],
        capture_output=True,
        env=env,
        text=True,
        timeout=10,
    )


def test_process_not_found_is_ignored_when_deployment_is_deployed(tmp_path):
    result = _run(
        tmp_path,
        push_message="Process not found",
        push_exit_code=1,
        deployments=[{"status": "DEPLOYED"}],
    )

    assert result.returncode == 0, result.stderr
    assert "deployment status is DEPLOYED" in result.stdout


def test_waits_for_deployment_to_reach_deployed_status(tmp_path):
    result = _run(
        tmp_path,
        push_message="Process not found",
        push_exit_code=1,
        deployments=[{"status": "DEPLOYING"}, {"status": "DEPLOYED"}],
    )

    assert result.returncode == 0, result.stderr
    assert "is DEPLOYING; waiting" in result.stdout
    assert "deployment status is DEPLOYED" in result.stdout


def test_process_not_found_remains_a_failure_when_deployment_is_not_deployed(
    tmp_path,
):
    result = _run(
        tmp_path,
        push_message="Process not found",
        push_exit_code=1,
        deployments=[{"status": "DEPLOYING"}],
    )

    assert result.returncode == 1
    assert "status is DEPLOYING" in result.stderr


def test_unrelated_push_error_is_not_overridden(tmp_path):
    result = _run(
        tmp_path,
        push_message="Some other cf error",
        push_exit_code=1,
        deployments=[{"status": "DEPLOYED"}],
    )

    assert result.returncode == 1
    assert "Some other cf error" in result.stdout

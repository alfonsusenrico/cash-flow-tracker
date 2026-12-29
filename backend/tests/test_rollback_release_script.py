"""Simulate scripts/rollback_release.sh locally: docker and curl are shims, the release tree is temporary.

The docker shim answers from the simulated host: which images exist and which the release's Compose
file names. No container or server is used.
"""
import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
CURRENT_SHA = "0123456789abcdef0123456789abcdef01234567"
TARGET_SHA = "fedcba9876543210fedcba9876543210fedcba98"
SERVICES = ("api", "frontend", "backup")

DOCKER_SHIM = """#!/bin/sh
printf 'docker %s | cwd=%s profiles=%s uid=%s\\n' "$*" "$(pwd -P)" "${COMPOSE_PROFILES:-}" "${BACKUP_UID:-}" >> "$SIM_LOG"
case " $* " in
  *" config --images "*) cat "$SIM_COMPOSE_IMAGES" ;;
  *" image inspect "*)
    for last; do :; done
    grep -Fxq "$last" "$SIM_HOST_IMAGES" || { echo "Error: No such image: $last" >&2; exit 1; } ;;
  *" up "*) exit "${SIM_UP_STATUS:-0}" ;;
  *" exec -T api "*) exit "${SIM_DATABASE_STATUS:-0}" ;;
  *" port web 80 "*) echo 127.0.0.1:8090 ;;
esac
"""

CURL_SHIM = """#!/bin/sh
for last; do :; done
printf 'curl %s\\n' "$last" >> "$SIM_LOG"
case "$last" in *"${SIM_FAILING_PATH:-no-such-path}") exit 22 ;; esac
"""


def release_images(sha: str) -> list[str]:
    return [f"cashflow-production-{service}:{sha}" for service in SERVICES]


class Host:
    """A simulated deployment host with a current release and an earlier one."""

    def __init__(self, tmp_path: Path):
        self.root = tmp_path / "srv"
        self.production = self.root / "production"
        self.log = tmp_path / "docker.log"
        self.log.touch()
        self.compose_images = [*release_images(TARGET_SHA), "postgres:16", "nginx:alpine"]
        self.host_images = [*release_images(TARGET_SHA), *release_images(CURRENT_SHA)]
        self.tmp_path = tmp_path
        for sha, migrations in ((TARGET_SHA, ("V1__base.sql",)), (CURRENT_SHA, ("V1__base.sql", "V2__synthetic.sql"))):
            self.add_release(sha, migrations)
        (self.production / "current").symlink_to(f"releases/{CURRENT_SHA}")
        shims = tmp_path / "bin"
        shims.mkdir()
        for name, content in (("docker", DOCKER_SHIM), ("curl", CURL_SHIM)):
            (shims / name).write_text(content, encoding="utf-8")
            (shims / name).chmod(0o755)

    def release(self, sha: str) -> Path:
        return self.production / "releases" / sha

    def add_release(self, sha: str, migrations: tuple[str, ...]) -> None:
        source = self.release(sha) / "source"
        for directory in ("scripts", "nginx", "db/migrations"):
            (source / directory).mkdir(parents=True)
        for script in ("rollback_release.sh", "release_storage.py"):
            shutil.copy(ROOT / "scripts" / script, source / "scripts" / script)
        (source / "docker-compose.yml").write_text("services: {}\n", encoding="utf-8")
        (source / "nginx/default.conf").write_text("", encoding="utf-8")
        for migration in migrations:
            (source / "db/migrations" / migration).write_text("SELECT 1;\n", encoding="utf-8")
        (self.release(sha) / "runtime.env").write_text(f"APP_IMAGE_TAG={sha}\n", encoding="utf-8")

    def rollback(self, sha: str = TARGET_SHA, **simulation: str) -> subprocess.CompletedProcess[str]:
        compose_images, host_images = self.tmp_path / "compose-images", self.tmp_path / "host-images"
        compose_images.write_text("\n".join(self.compose_images) + "\n", encoding="utf-8")
        host_images.write_text("\n".join(self.host_images) + "\n", encoding="utf-8")
        return subprocess.run(
            ["sh", str(self.production / "current/source/scripts/rollback_release.sh"), sha],
            env={
                "PATH": f"{self.tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}",
                "DEPLOY_ROOT": str(self.root),
                "SIM_LOG": str(self.log),
                "SIM_COMPOSE_IMAGES": str(compose_images),
                "SIM_HOST_IMAGES": str(host_images),
                **simulation,
            },
            capture_output=True, text=True, timeout=60,
        )

    def lines(self, fragment: str) -> list[str]:
        return [line for line in self.log.read_text(encoding="utf-8").splitlines() if fragment in line]

    def current(self) -> str:
        return os.readlink(self.production / "current")


@pytest.fixture
def host(tmp_path):
    return Host(tmp_path)


def assert_refused(host: Host, completed, reason: str) -> None:
    assert completed.returncode != 0
    assert reason in completed.stderr
    assert "no container was started or stopped" in completed.stderr
    assert not host.lines(" up ") and not host.lines("curl ")
    assert host.current() == f"releases/{CURRENT_SHA}"


def test_rollback_starts_the_target_images_then_promotes(host):
    completed = host.rollback()

    assert completed.returncode == 0, completed.stderr
    [started] = host.lines(" up ")
    command, context = started.split(" | ")
    assert command.endswith(
        "up --detach --no-build --no-deps --wait --wait-timeout 180 --remove-orphans api frontend web backup"
    )
    runtime_env = host.release(TARGET_SHA) / "runtime.env"
    assert f"--project-name cashflow-production --env-file {runtime_env}" in command
    assert context == f"cwd={(host.release(TARGET_SHA) / 'source').resolve()} profiles=backup uid={os.getuid()}"
    assert host.lines("curl ") == ["curl http://127.0.0.1:8090/healthz", "curl http://127.0.0.1:8090/api/health"]
    assert host.current() == f"releases/{TARGET_SHA}"
    assert not host.lines(" build") and not host.lines(" migrate") and not host.lines(" image rm ")


def test_rollback_says_that_migrations_stay_and_names_the_unknown_ones(host):
    completed = host.rollback()

    assert "Database migrations are not rolled back" in completed.stdout
    assert "- V2__synthetic.sql" in completed.stdout
    assert "V1__base.sql" not in completed.stdout


def test_a_missing_release_directory_is_refused(host):
    assert_refused(host, host.rollback("c" * 40), "Release directory is missing")


@pytest.mark.parametrize("value", ["../current", "latest", "HEAD", "", "ABCDEF0"])
def test_a_value_that_is_not_a_commit_is_refused(host, value):
    assert_refused(host, host.rollback(value), "Invalid release SHA format")


@pytest.mark.parametrize("filename", ["runtime.env", "source/docker-compose.yml", "source/nginx/default.conf"])
def test_an_incomplete_release_is_refused(host, filename):
    (host.release(TARGET_SHA) / filename).unlink()

    assert_refused(host, host.rollback(), "Release file is missing or invalid")


def test_a_release_from_before_image_tags_is_refused(host):
    host.compose_images = ["cashflow-production-api", "cashflow-production-frontend", "cashflow-production-backup"]

    assert_refused(host, host.rollback(), "deployed before release images were tagged")


@pytest.mark.parametrize("service", SERVICES)
def test_a_missing_image_is_refused(host, service):
    host.host_images.remove(f"cashflow-production-{service}:{TARGET_SHA}")

    assert_refused(host, host.rollback(), f"Image cashflow-production-{service}:{TARGET_SHA} is not on this host")


@pytest.mark.parametrize("simulation", [
    {"SIM_UP_STATUS": "1"}, {"SIM_FAILING_PATH": "/healthz"}, {"SIM_FAILING_PATH": "/api/health"},
    {"SIM_DATABASE_STATUS": "1"},
])
def test_an_unhealthy_target_is_not_promoted_and_names_the_way_back(host, simulation):
    completed = host.rollback(**simulation)

    assert completed.returncode != 0
    assert f"Release {TARGET_SHA} is not healthy" in completed.stderr
    assert f"current still points to releases/{CURRENT_SHA}" in completed.stderr
    assert f"rollback_release.sh {CURRENT_SHA}" in completed.stderr
    assert host.current() == f"releases/{CURRENT_SHA}"


def test_the_release_current_names_can_be_restored_after_a_failed_deploy(host):
    host.compose_images = release_images(CURRENT_SHA)

    completed = host.rollback(CURRENT_SHA)

    assert completed.returncode == 0, completed.stderr
    assert len(host.lines(" up ")) == 1
    assert host.current() == f"releases/{CURRENT_SHA}"


def test_the_script_is_executable_and_takes_one_release(host):
    assert stat.S_IMODE((ROOT / "scripts/rollback_release.sh").stat().st_mode) & stat.S_IXUSR
    completed = subprocess.run(["sh", str(ROOT / "scripts/rollback_release.sh")], capture_output=True, text=True)
    assert completed.returncode == 2 and "Usage:" in completed.stderr

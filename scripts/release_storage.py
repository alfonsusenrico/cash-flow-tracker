#!/usr/bin/env python3
"""Manage safe immutable release directories for Cash Flow Tracker.

Releases are stored in <environment_root>/releases/<commit_sha>/.
Atomic promotion updates the symlink <environment_root>/current -> releases/<commit_sha>.
Images tagged <compose_project>-<service>:<commit_sha> are kept as long as their release directory.
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import stat
import subprocess
import sys
from collections.abc import Iterable
from pathlib import Path

SHA_PATTERN = re.compile(r"^[0-9a-f]{7,40}$")
RELEASE_DIRECTORY_MODE = 0o750
PRIVATE_FILE_MODE = 0o600
DEFAULT_RETAINED_RELEASES = 3
# The services docker-compose.yml builds from a release's own source.
RELEASE_IMAGE_SERVICES = ("api", "frontend", "backup")
PROJECT_IMAGE_LABEL = "cash-flow-tracker.managed=true"
# Without these a release directory cannot be started again.
REQUIRED_RELEASE_FILES = ("runtime.env", "source/docker-compose.yml", "source/nginx/default.conf")
BACKUP_DIRECTORY_MODE = 0o700
BACKUP_DIR_VARIABLE = "BACKUP_HOST_DIR"
MIN_FREE_VARIABLE = "DEPLOY_MIN_FREE_GB"
DEFAULT_MIN_FREE_GB = 5
# Whole GiB from 1 to 9999: zero would disable the guard, and a fraction or unit suffix is ambiguous.
MIN_FREE_PATTERN = re.compile(r"^[1-9][0-9]{0,3}$")


class ReleaseStorageError(ValueError):
    """Raised when a release path or state is invalid."""


def _validate_sha(release_sha: str) -> str:
    if not SHA_PATTERN.fullmatch(release_sha):
        raise ReleaseStorageError(f"Invalid release SHA format: {release_sha}")
    return release_sha


def _lstat(path: Path) -> os.stat_result | None:
    try:
        return path.lstat()
    except FileNotFoundError:
        return None


def _require_directory(path: Path, *, create: bool, mode: int = RELEASE_DIRECTORY_MODE) -> None:
    status = _lstat(path)
    if status is not None and stat.S_ISLNK(status.st_mode):
        raise ReleaseStorageError(f"Release path must not be a symlink: {path}")
    if status is not None and not stat.S_ISDIR(status.st_mode):
        raise ReleaseStorageError(f"Release path must be a directory: {path}")
    if status is None:
        if not create:
            raise ReleaseStorageError(f"Required release directory is missing: {path}")
        path.mkdir(mode=mode, parents=True, exist_ok=True)
        status = _lstat(path)
        if status is None:
            raise ReleaseStorageError(f"Failed to create directory: {path}")

    try:
        os.chmod(path, mode)
    except PermissionError:
        pass


def _release_paths(environment_root: Path, release_sha: str) -> tuple[Path, Path]:
    release_sha = _validate_sha(release_sha)
    releases_root = environment_root / "releases"
    release_dir = releases_root / release_sha
    return releases_root, release_dir


def prepare_release(environment_root: Path, release_sha: str) -> Path:
    """Create and validate release tree before sensitive files are unpacked."""
    _require_directory(environment_root, create=True)
    releases_root, release_dir = _release_paths(environment_root, release_sha)
    _require_directory(releases_root, create=True)
    _require_directory(release_dir, create=True)
    return release_dir


def secure_release_file(release_dir: Path, filename: str) -> None:
    """Ensure a sensitive release file has strict root/user-private permissions."""
    path = release_dir / filename
    status = _lstat(path)
    if status is None or stat.S_ISLNK(status.st_mode) or not stat.S_ISREG(status.st_mode):
        raise ReleaseStorageError(f"Release file is missing or invalid: {path}")
    os.chmod(path, PRIVATE_FILE_MODE)


def verify_release(environment_root: Path, release_sha: str) -> Path:
    """Return a complete release directory that a rollback may start, without changing anything."""
    releases_root, release_dir = _release_paths(environment_root, release_sha)
    for directory in (environment_root, releases_root, release_dir):
        status = _lstat(directory)
        if status is None or not stat.S_ISDIR(status.st_mode):
            raise ReleaseStorageError(f"Release directory is missing or not a directory: {directory}")
    for filename in REQUIRED_RELEASE_FILES:
        status = _lstat(release_dir / filename)
        if status is None or not stat.S_ISREG(status.st_mode):
            raise ReleaseStorageError(f"Release file is missing or invalid: {release_dir / filename}")
    return release_dir


def promote_current(environment_root: Path, release_sha: str) -> None:
    """Atomically point current -> releases/<release_sha>."""
    releases_root, release_dir = _release_paths(environment_root, release_sha)
    _require_directory(environment_root, create=False)
    _require_directory(releases_root, create=False)
    _require_directory(release_dir, create=False)

    current = environment_root / "current"
    current_status = _lstat(current)
    if current_status is not None and not stat.S_ISLNK(current_status.st_mode):
        raise ReleaseStorageError(f"Current path exists and is not a symlink: {current}")

    temporary = environment_root / f".current-{release_sha}-{os.getpid()}"
    if _lstat(temporary) is not None:
        try:
            temporary.unlink()
        except OSError:
            pass

    os.symlink(f"releases/{release_sha}", temporary)
    os.replace(temporary, current)
    print(f"✔ Successfully promoted current -> releases/{release_sha}")


def _current_release_sha(environment_root: Path) -> str | None:
    current = environment_root / "current"
    status = _lstat(current)
    if status is None or not stat.S_ISLNK(status.st_mode):
        return None
    target = os.readlink(current)
    match = re.fullmatch(r"releases/([0-9a-fA-F0-9_.-]+)", target)
    return match.group(1) if match else None


def _running_release_shas(compose_project: str) -> set[str]:
    try:
        completed = subprocess.run(
            [
                "docker",
                "ps",
                "--filter",
                f"label=com.docker.compose.project={compose_project}",
                "--format",
                "{{.Image}}",
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        if completed.returncode != 0:
            return set()
        return {
            image.rsplit(":", 1)[-1]
            for image in completed.stdout.splitlines()
            if SHA_PATTERN.fullmatch(image.rsplit(":", 1)[-1])
        }
    except Exception:
        return set()


def cleanup_releases(
    environment_root: Path,
    *,
    compose_project: str,
    retain_count: int = DEFAULT_RETAINED_RELEASES,
) -> list[str]:
    """Prune older releases, keeping current, active container images, and the last N releases."""
    releases_root = environment_root / "releases"
    if not releases_root.exists():
        return []

    current_sha = _current_release_sha(environment_root)
    running_shas = _running_release_shas(compose_project)

    directories = [
        p for p in releases_root.iterdir()
        if p.is_dir() and not p.is_symlink() and SHA_PATTERN.fullmatch(p.name)
    ]
    directories.sort(key=lambda p: p.stat().st_mtime, reverse=True)

    protected: set[str] = set()
    if current_sha:
        protected.add(current_sha)
    protected.update(running_shas)

    retained: set[str] = {p.name for p in directories[:retain_count]}
    retained.update(protected)

    deleted: list[str] = []
    for directory in directories:
        if directory.name not in retained:
            print(f"🗑 Removing expired release: {directory.name}")
            shutil.rmtree(directory, ignore_errors=True)
            deleted.append(directory.name)

    return deleted


def _docker(*arguments: str) -> subprocess.CompletedProcess[str] | None:
    try:
        return subprocess.run(["docker", *arguments], check=False, capture_output=True, text=True)
    except OSError:
        return None


def cleanup_release_images(environment_root: Path, *, compose_project: str) -> list[str]:
    """Remove this project's images of releases that no longer have a directory.

    The host is shared: only the exact repositories this project builds are listed, only with this
    project's label, and only tags that are commits. Nothing is forced, so an image in use stays.
    """
    releases_root = environment_root / "releases"
    if not releases_root.is_dir():
        return []
    retained = {path.name for path in releases_root.iterdir()} | _running_release_shas(compose_project)

    removed: list[str] = []
    for service in RELEASE_IMAGE_SERVICES:
        repository = f"{compose_project}-{service}"
        listed = _docker(
            "image", "ls",
            "--filter", f"reference={repository}:*",
            "--filter", f"label={PROJECT_IMAGE_LABEL}",
            "--format", "{{.Repository}}:{{.Tag}}",
        )
        if listed is None or listed.returncode != 0:
            print(f"⚠️ Could not list images of {repository}; they were left in place.", file=sys.stderr)
            continue
        for image in listed.stdout.splitlines():
            name, _, tag = image.rpartition(":")
            if name != repository or not SHA_PATTERN.fullmatch(tag) or tag in retained:
                continue
            print(f"🗑 Removing expired release image: {image}")
            result = _docker("image", "rm", image)
            if result is None or result.returncode != 0:
                print(f"⚠️ Could not remove {image}; it was left in place.", file=sys.stderr)
                continue
            removed.append(image)
    return removed


def _read_env_value(env_file: Path, name: str) -> str:
    """Return the last value assigned to one variable, without reading or printing any other."""
    value = ""
    prefix = f"{name}="
    for line in env_file.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped.startswith(prefix):
            value = stripped[len(prefix):].strip()
    return value


def _is_within(path: Path, parent: Path) -> bool:
    return path == parent or parent in path.parents


def resolve_backup_dir(environment_root: Path, env_file: Path) -> Path:
    """Return the host directory for database dumps, creating it privately when missing.

    It defaults to <environment_root>/backups and must stay outside the release tree, which
    cleanup deletes, and outside Docker's own storage, which a lost volume takes with it.
    """
    configured = _read_env_value(env_file, BACKUP_DIR_VARIABLE)
    # ':' would split the Compose short volume syntax; control characters never form a path.
    if ":" in configured or not configured.isprintable():
        raise ReleaseStorageError(f"{BACKUP_DIR_VARIABLE} must be one absolute path without ':'")
    candidate = Path(configured) if configured else environment_root / "backups"
    if not candidate.is_absolute():
        raise ReleaseStorageError(f"{BACKUP_DIR_VARIABLE} must be an absolute path")

    backup_dir = candidate.resolve(strict=False)
    root = environment_root.resolve(strict=False)
    forbidden_parents = (root / "releases", Path("/var/lib/docker").resolve(strict=False))
    if backup_dir == Path("/") or backup_dir == root:
        raise ReleaseStorageError(f"{BACKUP_DIR_VARIABLE} must be a dedicated directory: {backup_dir}")
    for parent in forbidden_parents:
        if _is_within(backup_dir, parent):
            raise ReleaseStorageError(f"{BACKUP_DIR_VARIABLE} must not be inside {parent}: {backup_dir}")

    _require_directory(backup_dir, create=True, mode=BACKUP_DIRECTORY_MODE)
    if not os.access(backup_dir, os.W_OK | os.X_OK):
        raise ReleaseStorageError(f"Backup directory is not writable by the deploy user: {backup_dir}")
    return backup_dir


def resolve_min_free_gb(env_file: Path) -> int:
    """Return the free-space threshold in GiB that a deploy needs and below which backups warn."""
    configured = _read_env_value(env_file, MIN_FREE_VARIABLE)
    if not configured:
        return DEFAULT_MIN_FREE_GB
    if not MIN_FREE_PATTERN.fullmatch(configured):
        raise ReleaseStorageError(f"{MIN_FREE_VARIABLE} must be a whole number of GiB from 1 to 9999")
    return int(configured)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    p_prep = commands.add_parser("prepare")
    p_prep.add_argument("--environment-root", required=True, type=Path)
    p_prep.add_argument("--release-sha", required=True)

    p_sec = commands.add_parser("secure-file")
    p_sec.add_argument("--release-dir", required=True, type=Path)
    p_sec.add_argument("--filename", required=True)

    p_verify = commands.add_parser("verify-release")
    p_verify.add_argument("--environment-root", required=True, type=Path)
    p_verify.add_argument("--release-sha", required=True)

    p_prom = commands.add_parser("promote")
    p_prom.add_argument("--environment-root", required=True, type=Path)
    p_prom.add_argument("--release-sha", required=True)

    p_clean = commands.add_parser("cleanup")
    p_clean.add_argument("--environment-root", required=True, type=Path)
    p_clean.add_argument("--compose-project", required=True)
    p_clean.add_argument("--retain", type=int, default=DEFAULT_RETAINED_RELEASES)

    p_backup = commands.add_parser("backup-dir")
    p_backup.add_argument("--environment-root", required=True, type=Path)
    p_backup.add_argument("--env-file", required=True, type=Path)

    p_min_free = commands.add_parser("min-free-gb")
    p_min_free.add_argument("--env-file", required=True, type=Path)

    args = parser.parse_args()

    if args.command == "prepare":
        dir_path = prepare_release(args.environment_root, args.release_sha)
        print(str(dir_path))
    elif args.command == "secure-file":
        secure_release_file(args.release_dir, args.filename)
    elif args.command == "verify-release":
        try:
            print(str(verify_release(args.environment_root, args.release_sha)))
        except ReleaseStorageError as error:
            print(f"❌ {error}", file=sys.stderr)
            sys.exit(1)
    elif args.command == "promote":
        promote_current(args.environment_root, args.release_sha)
    elif args.command == "backup-dir":
        try:
            print(str(resolve_backup_dir(args.environment_root, args.env_file)))
        except ReleaseStorageError as error:
            print(f"❌ {error}", file=sys.stderr)
            sys.exit(1)
    elif args.command == "min-free-gb":
        try:
            print(resolve_min_free_gb(args.env_file))
        except ReleaseStorageError as error:
            print(f"❌ {error}", file=sys.stderr)
            sys.exit(1)
    elif args.command == "cleanup":
        deleted = cleanup_releases(
            args.environment_root,
            compose_project=args.compose_project,
            retain_count=args.retain,
        )
        if deleted:
            print(f"✔ Cleaned up {len(deleted)} old releases: {', '.join(deleted)}")
        else:
            print("✔ Release history within retention bounds, no deletions needed.")
        cleanup_release_images(args.environment_root, compose_project=args.compose_project)


if __name__ == "__main__":
    main()

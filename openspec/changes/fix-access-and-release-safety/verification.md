# Verification Record: `fix-access-and-release-safety`

- **Date:** 2026-12-29
- **Branch / base revision:** `fix/access-and-release-safety` from `origin/main` (`54800f3f`)
- **Revision tested:** `95637530` for the checks. The rehearsal ran the deploy script and image cleanup of `97d3af72`, unchanged since, and the rollback script of `6e12c816`.
- **Environment:** macOS with Docker Desktop (Engine 29.9.2, Compose 5.6.1), a disposable `postgres:16-alpine` migrated by Flyway 10 to version 60, Python 3.12, synthetic data only.

## Regression tests seen failing first
- `test_device_pairing.py`: six new cases got 200 instead of 403 from `/api-key/reset` with a phone key or a manual key.
- `test_client_address.py`: 12 cases failed with the earlier rule (count the socket peer), including two visitors sharing one login and one registration limit.
- `test_deploy_release_script.py`: five new cases failed with the earlier Compose file and deploy script.
- `test_rollback_release_script.py`: the script is new, so there was no earlier behaviour to fail.

## Checks
| Check | Result |
|---|---|
| Full backend suite (`SKIP_TEST_MIGRATIONS=1 REQUIRE_TEST_DATABASE=1 python -m pytest tests/ -ra`) | 2580 passed, 1 failed, 0 skipped of 2581 (59 new). The failure is `test_overview_of_2000_rows_reads_under_300_ms`, a wall-clock limit on credit code this change does not touch: median 322 ms while other work kept the machine's load average above 100. Alone it passed with a median of 178 ms. The full suite was then repeated in five parallel parts with one database each: 2581 passed, 0 failed, 0 skipped |
| `docker compose config --quiet`, with and without `--profile backup` | passed |
| `scripts/verify/backup_restore_roundtrip.sh` | 33 checks passed, 44 tables, Flyway version 60 |
| `shellcheck scripts/rollback_release.sh` | no findings |
| `openspec validate --all --strict` | root 87 passed, 0 failed; `mobile/` 10 passed, 0 failed |
| `git diff --check` | passed |
| Tracked signing files (`git ls-files`) | none; `git check-ignore` matches all four patterns outside `mobile/` too |

## Local release rehearsal
The real deploy script ran against real Docker under the Compose project `cft-rehearsal`, with port 18097, its own container names, and `ssh`, `scp` and `df` replaced by local shims. Three edits to the rehearsal copy: the project name, the healthcheck port, and no prune by the shared `cash-flow-tracker.managed` label.

1. **Pre-change release.** `origin/main` with its own deploy script. The web port listened on `0.0.0.0` and `[::]`. After 10 failed sign-ins by one visitor, a second visitor got 429.
2. **First deploy of this change on top of it.** Succeeded. API, frontend and backup ran images tagged with the commit, the web port listened on `127.0.0.1` only, and the earlier `latest` images stayed. The same sign-in test, with a different forged left-hand address on every request, limited the first visitor after 10 attempts, and the second got the normal 401.
3. **Rollback to the pre-change release.** Refused; `current` did not move.
4. **Two more deploys**, the second with an extra migration (V61). The pre-change release directory expired.
5. **Rollback to the release before V61.** The older API answered, `current` moved, the unknown migration was listed, and the PostgreSQL, Redis and Flyway containers kept their ids.
6. **Rollback with a wrong database password.** The first version of the script promoted it, because the API healthcheck never queries the database. After the database check was added (`6e12c816`), the same case failed, `current` did not move, and the printed command restored the previous release.
7. **A further deploy** removed the three images of the expired release. Decoys with the same tag in `cft-rehearsal-api-extra` and `cft-rehearsal-foreign` stayed, as did the `latest` images.

Every rehearsal container, volume, network and image was removed afterwards. Docker build cache was left.

## Not verified
- **Production.** No deploy, no server connection. The Compose version, the subnet of `cashflow-production_default` and the real `X-Forwarded-For` chain through Cloudflare are assumptions; the runbook gives the subnet check.
- **Disk use** of several image sets on the server.
- Frontend checks were not run: no frontend file changed. They run in CI.
- `actionlint` reports existing quoting notes in `deploy.yml`; no workflow file changed.

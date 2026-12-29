# Proposal: Fix Credential Access and Release Safety

> Approved by owner: 2026-12-29

## Why
Five defects weaken who can reach the application and whether a release can be undone:
1. **A phone key can mint another key.** `POST /auth/api-key/reset` accepts a Bearer key, so a leaked phone key can create a manual key that keeps working after the phone is revoked.
2. **All visitors share one rate limit.** `get_client_ip` returns the socket peer, which is always nginx, so one person guessing passwords uses up the login, registration and pairing limits for everybody. `TRUSTED_PROXY_CIDRS` is read but never used.
3. **The documented rollback does not restore old code.** Every deploy overwrites the same `latest` images, so `up --no-build` in an older release directory starts the newest code.
4. **The web port listens on every interface**, although the runbook says it is reachable only on `127.0.0.1`.
5. **Android signing keystores are not ignored outside `mobile/`**, in a public repository.

## Expected Outcome
- Only a signed-in browser can create or rotate a manual API key.
- One visitor reaching a limit does not lock out another, and a forged header cannot choose the address that is counted.
- The owner can return the running code to a retained earlier release with one command, which refuses when that release cannot be restored.
- The web port is reachable only from the host itself unless a deployment opts out.
- A signing keystore placed anywhere in the repository is ignored.

## What Changes
- `POST /auth/api-key/reset` requires a browser session.
- Client identity comes from `X-Forwarded-For` only behind a trusted proxy, and IPv6 clients are grouped by /64.
- Project images are tagged with the release commit, kept for exactly the retained releases, and removed with them.
- A new `scripts/rollback_release.sh` replaces the manual rollback steps in the runbook.
- The web port binds to `127.0.0.1` by default through `WEB_BIND_ADDRESS`.
- The root `.gitignore` covers `*.jks`, `*.keystore`, `key.properties` and `keystore.properties`.

## Non-goals
- No change to device revocation, which the companion performs with its own key when it re-pairs (design D2).
- No new Settings control to revoke a manual key; the gap is reported to the owner.
- No database migration, no automatic rollback after a failed deploy, and no reversal of migrations.
- No other change to the deploy sequence, backups, disk guard or GitHub workflows.

## Capabilities

### New Capabilities
*(None)*

### Modified Capabilities
- `web-api-key-management`: rotating the manual key requires a browser session.
- `authentication-abuse-protection`: defines the client address used by per-client limits.
- `release-pipeline`: commit-tagged images, cleanup of expired release images, a verified rollback and the loopback-only web port.
- `companion-releases`: signing keystores stay untracked.

*(No new project capability is added to `AGENTS.md`; the existing `deployed`, `multi-user` and `api-consumers` standards apply.)*

## Impact
- **API:** a Bearer call to `/api-key/reset` (all mounted prefixes) now gets 403 `session_required`. The companion never calls it. A script that rotated its own key must use web Settings instead.
- **Operations:** `docker-compose.yml`, `scripts/deploy_remote_release.sh`, `scripts/release_storage.py`, `scripts/rollback_release.sh`, `docs/production-deployment.md`, `docs/database-backups.md`, `.env.example`. Up to three or four releases of images stay on disk instead of one.
- **Backend:** `backend/app/core/config.py`, `backend/app/services/auth.py`, `backend/app/routers/auth.py`.
- **Access:** a direct connection to port 8090 through the LAN or Tailscale address stops working unless `WEB_BIND_ADDRESS` is set.

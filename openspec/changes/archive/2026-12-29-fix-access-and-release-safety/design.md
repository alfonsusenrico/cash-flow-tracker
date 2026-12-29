# Design: Fix Credential Access and Release Safety

## Context
Requests reach the API through Cloudflare, `cloudflared` on the host, `127.0.0.1:8090`, the nginx container and the API container. nginx sees the Docker bridge gateway as its peer and appends it to `X-Forwarded-For`; Cloudflare appends the real visitor address before that. A request therefore arrives as `<anything the visitor sent>, <visitor>, <gateway>`.

Releases live in `/opt/cash-flow-tracker/production/releases/<SHA>/`, with `current` pointing at the promoted one. The host is shared with other projects.

## Goals and Non-Goals
- **Goals:** close the credential-minting gap; count each visitor separately without trusting anything the visitor controls; make a retained release restorable; keep the deploy sequence recognisable.
- **Non-Goals:** automatic rollback, a registry, reversing migrations, a new Settings control.

## Decisions

### D1. Rotating the manual key uses `get_session_user`
The same dependency already guards pairing codes. It also refuses a request that carries both a session cookie and an `Authorization` header, because the CSRF check skips such requests.
- **Rejected:** allowing a manual key to rotate itself. It would keep a leaked manual key alive indefinitely.

### D2. Device revocation keeps accepting the phone's key
`DELETE /devices/{id}` removes access and never grants it. The companion calls it with its new key to remove its previous manual key after re-pairing (`mobile/openspec/specs/companion-pairing`). Requiring a session would break released phones, and the manual key they tried to revoke would stay active.
- **Accepted risk:** a leaked key can revoke the owner's other devices. They can be paired again.
- **Other routes checked:** pairing codes already need a session; the code exchange needs a single-use code; `GET /api-key` and `GET /devices` show only prefixes; registration needs the invite code; no password-change route exists.

### D3. The client is the right-most address that is not a trusted proxy
`X-Forwarded-For` is read only when the socket peer is in `TRUSTED_PROXY_CIDRS`. It is walked from the right, skipping trusted addresses, and the first other address is the client. Entries further left are never read, so a forged or malformed one has no effect. A missing header, a malformed entry met before the client, or a list of only trusted addresses falls back to the socket peer.
- **Rejected:** `CF-Connecting-IP` or `X-Real-IP`. nginx passes the first through untouched from any local caller, and the second holds the gateway.
- **Rejected:** uvicorn `--forwarded-allow-ips`. It would hide the peer from the application and place the rule outside the tested code.

### D4. IPv6 clients are grouped by /64
One subscriber usually controls a whole /64, so counting single addresses would make the limit meaningless. IPv4-mapped IPv6 addresses count as IPv4.

### D5. An invalid `TRUSTED_PROXY_CIDRS` trusts nobody
One bad entry disables forwarded addresses completely and logs a warning at startup. The limits then count the socket peer, as they did before this change. This matches how other invalid optional settings behave.
- **Rejected:** refusing to start, which turns a typing mistake into an outage.
- **Rejected:** skipping only the bad entry, which hides the mistake.

### D6. Images are named `<compose project>-<service>:<APP_IMAGE_TAG>`
The repository names stay what Compose generated before, so nothing else on the host changes. The deploy appends `APP_IMAGE_TAG=<SHA>` to the release's own `runtime.env`, so every later command that uses that file, including the restore procedure in `docs/database-backups.md`, resolves to that release's images. The default is `local`, which never matches a commit, so a command without the file cannot start an old `latest` image.
- **Rejected:** `latest` as default. After the first deploy it would still name pre-change images.
- **Rejected:** a registry. It adds a service and credentials for a single host.

### D7. Images live exactly as long as their release directory
`release_storage.py cleanup` decides which directories stay, then removes tags of this project's three repositories that are commit SHAs without a directory. It also requires the `cash-flow-tracker.managed=true` label, never uses force, and never touches `latest`, `local` or another repository. A failed removal is a warning.

### D8. The rollback replaces only the application containers
`scripts/rollback_release.sh <SHA>` checks the directory, its `runtime.env` and Compose file, that the release's own Compose file names the tagged images, and that all three images exist. It then starts `api`, `frontend`, `web` and `backup` with `--no-build --no-deps --wait`, checks the web port, the API through nginx and the API's own database connection, and only then promotes `current`.
- `--no-deps` keeps PostgreSQL, Redis and Flyway out of the rollback. Migrations are not reversed, and the script says so and lists the migrations the older release does not know.
- Rolling back to the release `current` already names is allowed: after a deploy that failed at service start, `current` names the old release while the new containers run.
- The database is checked separately because the API healthcheck never queries it: a release with an outdated password looks healthy.
- If the older release does not become healthy, `current` is not moved and the script says how to return.
- **Rejected:** a full `up`, which would run the older release's Flyway against a newer schema.

### D9. The web port binds to `${WEB_BIND_ADDRESS:-127.0.0.1}`
The tunnel and the deploy healthcheck both use `127.0.0.1:8090`. The production materializer does not carry `WEB_BIND_ADDRESS`, so production always uses the default.

## Data, API, and Failure Behaviour
- No schema or stored-data change. Rate-limit keys change shape; old counters expire within their window.
- A release deployed before this change has no tagged image, so the rollback refuses it and changes nothing.

## Risks
- **The Docker network is outside `172.16.0.0/12`.** Docker uses `192.168.0.0/16` once its first pools are exhausted. The peer is then untrusted and all visitors share one limit, as before. The runbook gives the check.
- **Disk use grows** by the changed layers of up to three more releases. The free-space guard still stops a deploy early.
- **A caller inside the trusted ranges can choose its address.** Only containers on this host and local processes are inside them.

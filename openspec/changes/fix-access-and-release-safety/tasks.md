# Tasks: Fix Credential Access and Release Safety

## Phase 1: Access
- [ ] 1.1 Require a browser session for `POST /auth/api-key/reset` and update the smoke script that rotated a key by Bearer.
  - Evidence: `backend/tests/test_device_pairing.py` cases for a phone key, a manual key, and a manual key with a session cookie fail before the fix and pass after it.
- [ ] 1.2 Resolve the client address behind trusted proxies, group IPv6 by /64, and fail safely on an invalid network.
  - Evidence: `backend/tests/test_client_address.py` covers the forged, malformed, missing, untrusted-peer, IPv6 and invalid-setting cases, and two visitors at the login route.
- Expected Result: only a browser session mints a manual key, and each visitor has their own limit.

## Phase 2: Release safety
- [ ] 2.1 Tag project images with the release commit and record the tag in the release's `runtime.env`.
  - Evidence: `backend/tests/test_deploy_release_script.py` and `docker compose config`.
- [ ] 2.2 Remove this project's release images together with their release directory.
  - Evidence: cleanup tests with a Docker shim, and the local rehearsal.
- [ ] 2.3 Add `scripts/rollback_release.sh` with its refusals.
  - Evidence: `backend/tests/test_rollback_release_script.py` and the local rehearsal.
- [ ] 2.4 Bind the web port to `127.0.0.1` by default.
  - Evidence: `docker compose config` and the rehearsal's published address.
- [ ] 2.5 Ignore signing keystores everywhere.
  - Evidence: `git check-ignore`, and `git ls-files` with no match.
- [ ] 2.6 Rewrite the rollback section of `docs/production-deployment.md` and correct related documents.
- Expected Result: a retained release can be restored with one command, and nothing outside this project is touched.

## Phase 3: Verification and delivery
- [ ] 3.1 Run the full backend suite, `openspec validate --all --strict`, `docker compose config`, the backup round trip and `git diff --check`; rehearse two deploys and a rollback on disposable containers. Record the results in `verification.md`.
- [ ] 3.2 After the owner accepts the result, archive this change, push the branch and report it.
- Expected Result: a verified branch ready for owner review.

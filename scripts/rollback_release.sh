#!/bin/sh
# Return the running application code to a retained release. Run on the production host, only with
# the owner's instruction (docs/production-deployment.md, section 5).
#
# Usage: sh scripts/rollback_release.sh <release SHA>
#   DEPLOY_ROOT             deployment root (default /opt/cash-flow-tracker)
#   DEPLOY_COMPOSE_PROJECT  Compose project (default cashflow-production)
#
# Database migrations are NOT rolled back: the older code runs on the current schema and data.
set -eu

if [ "$#" -ne 1 ]; then
  echo "Usage: $0 <release SHA>" >&2
  exit 2
fi

release_sha=$1
deploy_root=${DEPLOY_ROOT:-/opt/cash-flow-tracker}
environment_root="${deploy_root%/}/production"
compose_project=${DEPLOY_COMPOSE_PROJECT:-cashflow-production}
# Physical path: `current` moves to another release before this script ends.
script_dir=$(cd "$(dirname "$0")" && pwd -P)
storage="$script_dir/release_storage.py"

refuse() {
  echo "❌ $1" >&2
  echo "   Rollback refused: no container was started or stopped, and current was not moved." >&2
  exit 1
}

# A. Validate the release directory and its images before anything is started
release_dir=$(python3 "$storage" verify-release \
  --environment-root "$environment_root" \
  --release-sha "$release_sha") || refuse "Release ${release_sha} cannot be started."
runtime_env="$release_dir/runtime.env"

BACKUP_HOST_DIR=$(python3 "$storage" backup-dir \
  --environment-root "$environment_root" \
  --env-file "$runtime_env") || refuse "The backup directory of release ${release_sha} is not usable."
BACKUP_UID=$(id -u)
BACKUP_GID=$(id -g)
export BACKUP_HOST_DIR BACKUP_UID BACKUP_GID
export COMPOSE_PROFILES=backup

cd "$release_dir/source"
compose() {
  docker compose --project-name "$compose_project" --env-file "$runtime_env" "$@"
}

release_images=$(compose config --images) || refuse "The Compose configuration of release ${release_sha} is not valid."
for service in api frontend backup; do
  image="${compose_project}-${service}:${release_sha}"
  # Without this check a release from before image tagging would start whatever `latest` names.
  printf '%s\n' "$release_images" | grep -Fxq "$image" ||
    refuse "Release ${release_sha} does not run ${image}: it was deployed before release images were tagged. Deploy a revert commit instead."
  docker image inspect "$image" >/dev/null || refuse "Image ${image} is not on this host."
done

echo "⚠️ Database migrations are not rolled back: release ${release_sha} will run on the current schema and data."
unknown_migrations=$(
  for migration in "$environment_root"/releases/*/source/db/migrations/V*__*.sql; do
    name=${migration##*/}
    if [ -e "$migration" ] && [ ! -e "db/migrations/$name" ]; then echo "   - $name"; fi
  done | sort -u
)
if [ -n "$unknown_migrations" ]; then
  echo "   Migrations of other releases on this host that it does not know:"
  printf '%s\n' "$unknown_migrations"
fi

# B. Replace only the application containers: --no-deps keeps PostgreSQL, Redis and Flyway out of it
not_healthy() {
  current_release=$(readlink "$environment_root/current" || echo "no release")
  echo "❌ Release ${release_sha} is not healthy: $1" >&2
  echo "   current still points to ${current_release}, but containers of release ${release_sha} may be running." >&2
  echo "   Return to it with: sh ${script_dir}/rollback_release.sh ${current_release##*/}" >&2
  echo "   or deploy a corrected commit from GitHub Actions." >&2
  exit 1
}

echo "🚀 Starting release ${release_sha} from its existing images..."
compose up --detach --no-build --no-deps --wait --wait-timeout 180 --remove-orphans \
  api frontend web backup || not_healthy "its containers did not become healthy."

echo "🩺 Verifying the web port and the API behind it..."
web_address=$(compose port web 80) || not_healthy "its web port is not published."
for path in /healthz /api/health; do
  curl --fail --silent --show-error --max-time 15 --retry 5 --retry-delay 2 --retry-all-errors \
    "http://${web_address}${path}" >/dev/null || not_healthy "http://${web_address}${path} did not answer."
done

# The healthchecks above never query the database, so a release with an outdated password passes them.
compose exec -T api python -c \
  "import os, psycopg; psycopg.connect(os.environ['DATABASE_URL'], connect_timeout=10).execute('SELECT 1 FROM users LIMIT 1')" \
  </dev/null || not_healthy "its API cannot read the database."

# C. Promote only a healthy release
python3 "$storage" promote --environment-root "$environment_root" --release-sha "$release_sha"
echo "✅ Rolled back to release ${release_sha}. The next push to main deploys the newest commit again."

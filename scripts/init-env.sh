#!/usr/bin/env bash
# Create .env for this host from .env.example: generates secrets and fills in
# the current user's UID and the host's address. Refuses to overwrite an
# existing .env (the Fernet key and DB password must stay stable per host).
#
# Usage: scripts/init-env.sh [public-host-or-ip]
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ -f .env ]]; then
  echo ".env already exists; not overwriting. Delete it first to regenerate." >&2
  exit 1
fi

rand() { python3 -c "import secrets; print(secrets.token_urlsafe($1))"; }
fernet() { python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"; }

host="${1:-$(hostname -I 2>/dev/null | awk '{print $1}')}"
host="${host:-localhost}"
admin_password="$(rand 12)"

sed \
  -e "s|__UID__|$(id -u)|" \
  -e "s|__HOST__|${host}|" \
  -e "s|__PG__|$(rand 24)|" \
  -e "s|__FERNET__|$(fernet)|" \
  -e "s|__JWT__|$(rand 48)|" \
  -e "s|__ADMIN__|${admin_password}|" \
  .env.example > .env
chmod 600 .env

mkdir -p dags logs plugins config

port="$(grep -E '^AIRFLOW_HOST_PORT=' .env | cut -d= -f2)"
echo "Created .env"
echo "  UI:       http://${host}:${port}"
echo "  login:    admin / ${admin_password}"
echo "Next: docker compose build && docker compose up -d"

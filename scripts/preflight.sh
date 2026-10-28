#!/bin/sh

set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"

failures=0

pass() {
  printf 'OK   %s\n' "$1"
}

fail() {
  printf 'FAIL %s\n' "$1" >&2
  failures=$((failures + 1))
}

if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
  compose='docker compose'
elif command -v docker-compose >/dev/null 2>&1; then
  compose='docker-compose'
else
  fail 'Docker Compose is not available (install `docker compose` or `docker-compose`).'
  compose=''
fi

if command -v git >/dev/null 2>&1; then
  pass 'Git is available.'
else
  fail 'Git is not available.'
fi

if [ -f .env ]; then
  pass '.env exists.'
else
  fail '.env is missing; run `cp .env.example .env`.'
fi

if [ -n "$compose" ]; then
  if $compose config --quiet; then
    pass "Compose configuration is valid ($compose)."
  else
    fail 'Compose configuration is invalid.'
  fi
fi

if [ "${1:-}" = '--running' ]; then
  if [ -z "$compose" ]; then
    fail 'Cannot check running services without Docker Compose.'
  else
    for service in kafka cassandra mysql puller loader consumer dashboard; do
      container_id=$($compose ps -q "$service")
      if [ -z "$container_id" ]; then
        fail "$service is not running."
        continue
      fi

      health=$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$container_id")
      if [ "$health" = 'healthy' ]; then
        pass "$service is healthy."
      elif [ "$health" = 'running' ]; then
        pass "$service is running (no health check)."
      else
        fail "$service status is $health."
      fi
    done
  fi
elif [ "${1:-}" != '' ]; then
  fail 'Unknown option. Usage: ./scripts/preflight.sh [--running]'
fi

if [ "$failures" -ne 0 ]; then
  printf '\nPreflight found %s issue(s).\n' "$failures" >&2
  exit 1
fi

printf '\nPreflight passed.\n'

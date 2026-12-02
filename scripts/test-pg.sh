#!/bin/sh
# Run the test suite against a throwaway Postgres in Docker.
#   scripts/test-pg.sh            # all tests
# ERRAND_PG_IMAGE and ERRAND_PG_PORT override the image and host port.
set -eu

image=${ERRAND_PG_IMAGE:-postgres:17-alpine}
port=${ERRAND_PG_PORT:-54349}
name=errand-test-pg-$$

docker run -d --rm --name "$name" \
  -e POSTGRES_USER=errand -e POSTGRES_PASSWORD=errand -e POSTGRES_DB=errand \
  -p "127.0.0.1:$port:5432" "$image" >/dev/null
trap 'docker stop "$name" >/dev/null' EXIT INT TERM

# Over TCP, so this waits past the image's init-time server (socket only).
tries=0
until docker exec "$name" pg_isready -q -h 127.0.0.1 -U errand -d errand; do
  tries=$((tries + 1))
  if [ "$tries" -gt 60 ]; then
    echo "Postgres did not start" >&2
    exit 1
  fi
  sleep 0.5
done

cd "$(dirname "$0")/.."
ERRAND_TEST_PG_URL="postgresql://errand:errand@127.0.0.1:$port/errand" \
  dune test --root . --force "$@"

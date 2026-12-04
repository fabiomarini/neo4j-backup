#!/usr/bin/env bash
# neo4j-admin database backup CLI check: the command provider is discovered from lib/, the streamed
# .backup artifact is written over Bolt, and neo4j-admin database load accepts it, both hot
# (stop app, load, start in the running server) and cold (fresh store, restored server).
set -euo pipefail

cd "$(dirname "$0")/.."

IMAGE=${IMAGE:-graphstack/dozerdb:2026.10.2-1.2.1}
JAR=target/neo4j-hot-backup-2026.10.2.0.jar
RUN=cli-$$
SRC=nhb-cli-$RUN
RESTORED_C=nhb-cli-rc-$RUN
WORK=$(mktemp -d)
mkdir -p "$WORK/cli-out" "$WORK/all-out" "$WORK/restore"
chmod 777 "$WORK/cli-out" "$WORK/all-out" "$WORK/restore"

on_exit() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "--- CLI backup test failed (exit $rc), diagnostics ---" >&2
    if docker inspect "$SRC" >/dev/null 2>&1; then
      echo "--- docker logs $SRC (tail 40) ---" >&2
      docker logs --tail 40 "$SRC" >&2 2>&1 || true
    fi
  fi
  docker rm -f "$SRC" "$RESTORED_C" >/dev/null 2>&1 || true
}
trap on_exit EXIT

cs() {
  local c=$1; shift
  docker exec "$c" cypher-shell -u neo4j -p smoketest1 --format plain "$@"
}

wait_ready() {
  local c=$1
  for _ in $(seq 1 120); do
    if cs "$c" "RETURN 1" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "FAIL: $c not ready after 120 s" >&2
  return 1
}

fail() { echo "FAIL: $*" >&2; exit 1; }

[ -f "$JAR" ] || fail "build first: ./mvnw -q package -DskipTests"

echo "== start $SRC (plugin in plugins/, CLI command in lib/)"
docker run -d --name "$SRC" \
  -e NEO4J_AUTH=neo4j/smoketest1 \
  -e NEO4J_server_backup_directory=/backups \
  -e NEO4J_dbms_security_procedures_unrestricted='backup.*,restore.*' \
  -v "$PWD/$JAR:/plugins/neo4j-hot-backup-2026.10.2.0.jar:ro" \
  -v "$PWD/$JAR:/var/lib/neo4j/lib/neo4j-hot-backup-2026.10.2.0.jar" \
  -v "$WORK/cli-out:/cli-out" \
  -v "$WORK/all-out:/all-out" \
  "$IMAGE" >/dev/null
wait_ready "$SRC"

echo "== the command is registered"
docker exec -e NEO4J_ACCEPT_LICENSE_AGREEMENT=yes "$SRC" neo4j-admin database backup --help >/dev/null \
  || fail "neo4j-admin database backup not registered"

echo "== seed app via DozerDB"
cs "$SRC" "CREATE DATABASE app"
cs "$SRC" "USE app UNWIND range(1,500) AS i CREATE (:App {i:i})" >/dev/null

echo "== neo4j-admin database backup --database=app"
docker exec -e NEO4J_ACCEPT_LICENSE_AGREEMENT=yes -e NEO4J_PASSWORD=smoketest1 "$SRC" \
  neo4j-admin database backup --from=localhost:7687 --database=app --to-path=/cli-out \
  || fail "database backup of app failed"
[ -s "$WORK/cli-out/app.backup" ] || fail "app.backup missing or empty"

echo "== neo4j-admin database backup --all"
docker exec -e NEO4J_ACCEPT_LICENSE_AGREEMENT=yes -e NEO4J_PASSWORD=smoketest1 "$SRC" \
  neo4j-admin database backup --from=localhost:7687 --all --to-path=/all-out \
  || fail "database backup --all failed"
for db in system neo4j app; do
  [ -s "$WORK/all-out/$db.backup" ] || fail "--all produced no $db.backup"
done

echo "== writes after the backup, then stop app (no WAIT: enterprise gate; poll status)"
cs "$SRC" "USE app UNWIND range(1,250) AS i CREATE (:Extra {i:i})" >/dev/null
docker exec "$SRC" cypher-shell -u neo4j -p smoketest1 -d system "STOP DATABASE app"
wait_status() {
  local want=$1
  for _ in $(seq 1 60); do
    S=$(cs "$SRC" "SHOW DATABASE app YIELD currentStatus RETURN currentStatus" | tail -1)
    [ "$S" = "\"$want\"" ] && return 0
    sleep 1
  done
  return 1
}
wait_status offline || fail "app did not go offline (status $S)"

echo "== neo4j-admin database load accepts the .backup artifact (running server)"
docker exec -e NEO4J_ACCEPT_LICENSE_AGREEMENT=yes "$SRC" neo4j-admin database load app --from-path=/cli-out --overwrite-destination=true \
  || fail "database load of app.backup failed"

echo "== start app from system (recovery replays the copied log)"
docker exec "$SRC" cypher-shell -u neo4j -p smoketest1 -d system "START DATABASE app"
wait_status online || fail "app did not come back online (status $S)"
COUNT=$(cs "$SRC" "USE app MATCH (n) RETURN count(n)" | tail -1)
[ "$COUNT" = "500" ] || fail "after hot CLI load app count $COUNT != 500"
EXTRA=$(cs "$SRC" "USE app MATCH (n:Extra) RETURN count(n)" | tail -1)
[ "$EXTRA" = "0" ] || fail "Extra nodes survived the hot load: $EXTRA"

echo "== cold-load the .backup artifacts into a fresh store"
docker run --rm -v "$WORK/all-out:/from" -v "$WORK/restore:/data" "$IMAGE" \
  neo4j-admin database load system --from-path=/from --overwrite-destination=true \
  && docker run --rm -v "$WORK/all-out:/from" -v "$WORK/restore:/data" "$IMAGE" \
  neo4j-admin database load neo4j --from-path=/from --overwrite-destination=true \
  && docker run --rm -v "$WORK/all-out:/from" -v "$WORK/restore:/data" "$IMAGE" \
  neo4j-admin database load app --from-path=/from --overwrite-destination=true \
  || fail "database load of .backup artifacts failed"

echo "== start restored server (recovery replays the copied logs)"
docker run -d --name "$RESTORED_C" \
  -e NEO4J_AUTH=neo4j/smoketest1 \
  -v "$WORK/restore:/data" \
  "$IMAGE" >/dev/null
wait_ready "$RESTORED_C"
COUNT=$(cs "$RESTORED_C" "USE app MATCH (n) RETURN count(n)" | tail -1)
[ "$COUNT" = "500" ] || fail "restored app count $COUNT != 500"
EXTRA=$(cs "$RESTORED_C" "USE app MATCH (n:Extra) RETURN count(n)" | tail -1)
[ "$EXTRA" = "0" ] || fail "Extra nodes survived the restore: $EXTRA"
LIVE=$(cs "$SRC" "RETURN 1" | tail -1)
[ "$LIVE" = "1" ] || fail "source server not answering throughout"

echo "CLI BACKUP OK"

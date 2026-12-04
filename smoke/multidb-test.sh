#!/usr/bin/env bash
# DozerDB multi-database check: CREATE DATABASE (a DozerDB feature on Community),
# backup.all() over system + neo4j + the new database, restore the new database
# into a fresh store, start it (recovery), assert its count.
set -euo pipefail

cd "$(dirname "$0")/.."

IMAGE=${IMAGE:-graphstack/dozerdb:2026.10.2-1.2.1}
RUN=mdt-$$
SRC=nhb-mdt-src-$RUN
RESTORED_C=nhb-mdt-restored-$RUN
WORK=$(mktemp -d)
mkdir -p "$WORK/backups" "$WORK/restore"
chmod 777 "$WORK/backups" "$WORK/restore"

on_exit() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "--- multi-db test failed (exit $rc), diagnostics ---" >&2
    for c in "$SRC" "$RESTORED_C"; do
      if docker inspect "$c" >/dev/null 2>&1; then
        echo "--- docker logs $c (tail 40) ---" >&2
        docker logs --tail 40 "$c" >&2 2>&1 || true
      fi
    done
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

echo "== start $SRC"
docker run -d --name "$SRC" \
  -e NEO4J_AUTH=neo4j/smoketest1 \
  -e NEO4J_server_backup_directory=/backups \
  -e NEO4J_dbms_security_procedures_unrestricted='backup.*,restore.*' \
  -v "$PWD/target/neo4j-hot-backup-2026.10.2.0.jar:/plugins/neo4j-hot-backup-2026.10.2.0.jar:ro" \
  -v "$WORK/backups:/backups" \
  "$IMAGE" >/dev/null
wait_ready "$SRC"

echo "== create app database via DozerDB"
cs "$SRC" "CREATE DATABASE app"
cs "$SRC" "USE app UNWIND range(1,500) AS i CREATE (:App {i:i})" >/dev/null

echo "== backup.all() sees three databases"
ALL=$(cs "$SRC" "CALL backup.all() YIELD database, status RETURN database, status")
echo "$ALL"
for db in system neo4j app; do
  echo "$ALL" | grep -Eq "^\"$db\", \"ok\"$" || fail "backup.all() has no ok row for $db"
done

echo "== hot restore app into the running server"
APP_DUMP=$(basename "$(ls "$WORK/backups"/app-*.dump | head -1)")
cs "$SRC" "USE app UNWIND range(1,250) AS i CREATE (:Extra {i:i})" >/dev/null
BEFORE=$(cs "$SRC" "USE app MATCH (n) RETURN count(n)" | tail -1)
[ "$BEFORE" = "750" ] || fail "before hot restore app count $BEFORE != 750"
STATUS=$(cs "$SRC" "CALL restore.database('app', '$APP_DUMP') YIELD status RETURN status" | tail -1)
[ "$STATUS" = '"ok"' ] || fail "restore.database('app') status $STATUS"
AFTER=$(cs "$SRC" "USE app MATCH (n) RETURN count(n)" | tail -1)
[ "$AFTER" = "500" ] || fail "after hot restore app count $AFTER != 500"
EXTRA=$(cs "$SRC" "USE app MATCH (n:Extra) RETURN count(n)" | tail -1)
[ "$EXTRA" = "0" ] || fail "Extra nodes survived the restore: $EXTRA"

echo "== hot restore neo4j (default database) from system"
N4J_DUMP=$(basename "$(ls "$WORK/backups"/neo4j-*.dump | head -1)")
cs "$SRC" "UNWIND range(1,100) AS i CREATE (:Extra {i:i})" >/dev/null
STATUS=$(docker exec "$SRC" cypher-shell -u neo4j -p smoketest1 --format plain -d system \
  "CALL restore.database('neo4j', '$N4J_DUMP') YIELD status RETURN status" | tail -1)
[ "$STATUS" = '"ok"' ] || fail "restore.database('neo4j') status $STATUS"
COUNT=$(cs "$SRC" "MATCH (n) RETURN count(n)" | tail -1)
[ "$COUNT" = "0" ] || fail "after hot restore neo4j count $COUNT != 0"
LIVE=$(cs "$SRC" "RETURN 1" | tail -1)
[ "$LIVE" = "1" ] || fail "server not answering after hot restores"

echo "== restore app into a fresh store"
DUMP=$(ls "$WORK/backups"/app-*.dump | head -1)
[ -n "$DUMP" ] || fail "no app dump produced"
cp "$DUMP" "$WORK/restore/app.dump"
cp "$(ls "$WORK/backups"/neo4j-*.dump | head -1)" "$WORK/restore/neo4j.dump"
cp "$(ls "$WORK/backups"/system-*.dump | head -1)" "$WORK/restore/system.dump"
docker run --rm -v "$WORK/restore:/data" -v "$WORK/restore:/from" "$IMAGE" \
  neo4j-admin database load neo4j --from-path=/from --overwrite-destination=true \
  && docker run --rm -v "$WORK/restore:/data" -v "$WORK/restore:/from" "$IMAGE" \
  neo4j-admin database load system --from-path=/from --overwrite-destination=true \
  && docker run --rm -v "$WORK/restore:/data" -v "$WORK/restore:/from" "$IMAGE" \
  neo4j-admin database load app --from-path=/from --overwrite-destination=true \
  || fail "neo4j-admin database load failed"

echo "== start restored server (recovery on system, neo4j and app)"
# Every restored store was loaded from a backup; the server must start them all after recovery.
docker run -d --name "$RESTORED_C" \
  -e NEO4J_AUTH=neo4j/smoketest1 \
  -v "$WORK/restore:/data" \
  "$IMAGE" >/dev/null
wait_ready "$RESTORED_C"
COUNT=$(cs "$RESTORED_C" "USE app MATCH (n:App) RETURN count(n)" | tail -1)
echo "restored app count=$COUNT"
[ "$COUNT" = "500" ] || fail "restored app count $COUNT != 500"

echo "MULTIDB OK"

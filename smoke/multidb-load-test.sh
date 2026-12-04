#!/usr/bin/env bash
# Multi-database hot backup under sustained write load.
#
# Every user database keeps one invariant: all :Inv nodes always carry the same v
# (each writer transaction increments all of them in one transaction). A backup that
# copies store pages written by a transaction that is missing from the copied
# transaction log leaves a mix of old/new values and fails the min(v) == max(v)
# assertion after restore. A consistent backup always restores one uniform value.
#
# Also checks:
#  - backup.all() over system + neo4j + app1 + app2 while all user databases are loaded
#  - hot restore of app1 into the running server while app2 keeps serving writes
#  - cold restore of every dump (including system) into a fresh store, recovery, counts,
#    invariants and neo4j-admin database check
set -euo pipefail

cd "$(dirname "$0")/.."

IMAGE=${IMAGE:-graphstack/dozerdb:2026.10.2-1.2.1}
JAR=target/neo4j-hot-backup-2026.10.2.0.jar
RUN=load-$$
SRC=nhb-load-$RUN
RESTORED=nhb-load-rc-$RUN
WORK=$(mktemp -d)
mkdir -p "$WORK/backups" "$WORK/restore" "$WORK/data"
chmod 777 "$WORK/backups" "$WORK/restore" "$WORK/data"

PIDS=()
cleanup_pids() {
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  PIDS=()
}
on_exit() {
  local rc=$?
  cleanup_pids
  if [ "$rc" -ne 0 ]; then
    echo "--- multi-db load test failed (exit $rc), diagnostics ---" >&2
    for c in "$SRC" "$RESTORED"; do
      if docker inspect "$c" >/dev/null 2>&1; then
        echo "--- docker logs $c (tail 60) ---" >&2
        docker logs --tail 60 "$c" >&2 2>&1 || true
        echo "--- $c backup log lines ---" >&2
        docker exec "$c" sh -c 'grep -i backup /logs/debug.log | tail -60' >&2 2>&1 || true
      fi
    done
    ls -la "$WORK/backups" >&2 2>&1 || true
  fi
  docker rm -f "$SRC" "$RESTORED" >/dev/null 2>&1 || true
}
trap on_exit EXIT

cs() {
  local c=$1; shift
  docker exec "$c" cypher-shell -u neo4j -p smoketest1 --format plain "$@"
}

wait_ready() {
  local c=$1
  for _ in $(seq 1 180); do
    if cs "$c" "RETURN 1" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "FAIL: $c not ready after 180 s" >&2
  return 1
}

wait_status() { # wait_status <container> <db> <want>
  local c=$1 db=$2 want=$3 s
  for _ in $(seq 1 120); do
    s=$(cs "$c" -d system "SHOW DATABASE $db YIELD currentStatus RETURN currentStatus" | tail -1)
    [ "$s" = "\"$want\"" ] && return 0
    sleep 1
  done
  echo "FAIL: $c/$db did not become $want (last $s)" >&2
  return 1
}

fail() { echo "FAIL: $*" >&2; exit 1; }

[ -f "$JAR" ] || fail "build first: ./mvnw -q package -DskipTests"

PAYLOAD=$(head -c 768 /dev/urandom | base64 | tr -d '\n')
INV_NODES=2000
FILLER_NODES=${FILLER_NODES:-80000}

echo "== start $SRC (small page cache, small tx logs, plugin in plugins/ and lib/)"
docker run -d --name "$SRC" \
  -e NEO4J_AUTH=neo4j/smoketest1 \
  -e NEO4J_server_backup_directory=/backups \
  -e NEO4J_dbms_security_procedures_unrestricted='backup.*,restore.*' \
  -e NEO4J_server_memory_heap_max__size=1g \
  -e NEO4J_dbms_memory_pagecache_size=24m \
  -e NEO4J_db_tx__log_rotation_size=256K \
  -v "$PWD/$JAR:/plugins/neo4j-hot-backup-2026.10.2.0.jar:ro" \
  -v "$PWD/$JAR:/var/lib/neo4j/lib/neo4j-hot-backup-2026.10.2.0.jar" \
  -v "$WORK/backups:/backups" \
  "$IMAGE" >/dev/null
wait_ready "$SRC"

echo "== create app1 and app2 (DozerDB multi-database)"
for db in app1 app2; do
  cs "$SRC" -d system "CREATE DATABASE $db"
  wait_status "$SRC" "$db" online
done

seed() { # seed <db>
  local db=$1
  echo "== seed $db: $INV_NODES invariant nodes + $FILLER_NODES filler nodes"
  cs "$SRC" -d "$db" \
    "CALL { WITH $INV_NODES AS n UNWIND range(1, n) AS i CREATE (:Inv {i:i, v:0}) } IN TRANSACTIONS OF 500 ROWS" >/dev/null
  cs "$SRC" -d "$db" \
    "CALL { WITH $FILLER_NODES AS n UNWIND range(1, n) AS i CREATE (:Filler {i:i, p:'$PAYLOAD'}) } IN TRANSACTIONS OF 5000 ROWS" >/dev/null
}
seed app1
seed app2

inv_writer() { # inv_writer <db>: one big transaction incrementing every :Inv node
  local db=$1
  while :; do
    cs "$SRC" -d "$db" "MATCH (n:Inv) SET n.v = n.v + 1" >/dev/null 2>&1 || return 0
  done
}

churn_writer() { # churn_writer <db>: dirty lots of pages to force page-cache eviction
  local db=$1
  while :; do
    cs "$SRC" -d "$db" \
      "UNWIND range(1,2000) AS i CREATE (:Churn {p:'$PAYLOAD'})" >/dev/null 2>&1 || return 0
  done
}

echo "== start writers on app1 and app2"
inv_writer app1 & A_INV=$!
churn_writer app1 & A_CHURN=$!
inv_writer app2 & B_INV=$!
churn_writer app2 & B_CHURN=$!
PIDS=("$A_INV" "$A_CHURN" "$B_INV" "$B_CHURN")
sleep 3
for p in "${PIDS[@]}"; do kill -0 "$p" 2>/dev/null || fail "a writer died before the backup"; done

echo "== backup.all() while app1 and app2 are under write load"
ALL=$(cs "$SRC" -d system "CALL backup.all() YIELD database, status RETURN database, status")
echo "$ALL"
for db in system neo4j app1 app2; do
  echo "$ALL" | grep -Eq "^\"$db\", \"ok\"$" || fail "backup.all() has no ok row for $db"
done

echo "== dumps produced"
ls -la "$WORK/backups" >&2
for db in system neo4j app1 app2; do
  ls "$WORK/backups"/"$db"-*.dump >/dev/null 2>&1 || fail "no $db dump produced"
done

echo "== hot restore app1 while app2 keeps writing"
APP1_DUMP=$(basename "$(ls "$WORK/backups"/app1-*.dump | head -1)")
# Stop only app1's writers: its target database goes offline during the restore.
# app2's writers keep running throughout.
kill "$A_INV" "$A_CHURN" 2>/dev/null || true
PIDS=("$B_INV" "$B_CHURN")
wait_status "$SRC" app1 online
STATUS=$(cs "$SRC" -d system "CALL restore.database('app1', '$APP1_DUMP') YIELD status RETURN status" | tail -1)
[ "$STATUS" = '"ok"' ] || fail "restore.database('app1') status $STATUS"
wait_status "$SRC" app1 online

APP1_COUNT=$(cs "$SRC" -d app1 "MATCH (n:Inv) RETURN count(n)" | tail -1)
[ "$APP1_COUNT" = "$INV_NODES" ] || fail "hot-restored app1 Inv count $APP1_COUNT != $INV_NODES"
APP1_RANGE=$(cs "$SRC" -d app1 "MATCH (n:Inv) RETURN min(n.v), max(n.v)" | tail -1)
APP1_MIN=$(echo "$APP1_RANGE" | cut -d, -f1 | tr -d ' ')
APP1_MAX=$(echo "$APP1_RANGE" | cut -d, -f2 | tr -d ' ')
[ "$APP1_MIN" = "$APP1_MAX" ] || fail "hot-restored app1 invariant broken: min=$APP1_MIN max=$APP1_MAX"

# app2 was never restored; it must have kept serving and still hold its invariant.
APP2_RANGE=$(cs "$SRC" -d app2 "MATCH (n:Inv) RETURN min(n.v), max(n.v)" | tail -1)
APP2_MIN=$(echo "$APP2_RANGE" | cut -d, -f1 | tr -d ' ')
APP2_MAX=$(echo "$APP2_RANGE" | cut -d, -f2 | tr -d ' ')
[ "$APP2_MIN" = "$APP2_MAX" ] || fail "app2 invariant broken after app1 hot restore: min=$APP2_MIN max=$APP2_MAX"
[ "$(cs "$SRC" -d app2 "RETURN 1" | tail -1)" = "1" ] || fail "app2 stopped serving during app1 hot restore"

kill "$B_INV" "$B_CHURN" 2>/dev/null || true
PIDS=()

echo "== cold restore every dump (system + neo4j + app1 + app2)"
for db in system neo4j app1 app2; do
  DUMP=$(ls "$WORK/backups"/"$db"-*.dump | head -1)
  cp "$DUMP" "$WORK/restore/$db.dump"
done
for db in system neo4j app1 app2; do
  docker run --rm -v "$WORK/restore:/from" -v "$WORK/data:/data" "$IMAGE" \
    neo4j-admin database load "$db" --from-path=/from --overwrite-destination=true >/dev/null \
    || fail "neo4j-admin database load $db failed"
done

echo "== start restored server (recovery on every database)"
docker run -d --name "$RESTORED" \
  -e NEO4J_AUTH=neo4j/smoketest1 \
  -v "$WORK/data:/data" \
  "$IMAGE" >/dev/null
wait_ready "$RESTORED"

for db in neo4j app1 app2; do
  COUNT=$(cs "$RESTORED" -d "$db" "MATCH (n:Inv) RETURN count(n)" | tail -1)
  RANGE=$(cs "$RESTORED" -d "$db" "MATCH (n:Inv) RETURN min(n.v), max(n.v)" | tail -1)
  MIN=$(echo "$RANGE" | cut -d, -f1 | tr -d ' ')
  MAX=$(echo "$RANGE" | cut -d, -f2 | tr -d ' ')
  echo "restored $db: Inv count=$COUNT min(v)=$MIN max(v)=$MAX"
  if [ "$db" != "neo4j" ]; then
    [ "$COUNT" = "$INV_NODES" ] || fail "restored $db Inv count $COUNT != $INV_NODES"
  fi
  [ "$MIN" = "$MAX" ] || fail "restored $db invariant broken (torn transaction): min=$MIN max=$MAX"
done

echo "== stop restored server and consistency-check every database"
docker stop -t 120 "$RESTORED" >/dev/null
for db in system neo4j app1 app2; do
  docker run --rm -v "$WORK/data:/data" "$IMAGE" neo4j-admin database check "$db" >/dev/null \
    || fail "neo4j-admin database check $db failed"
done

echo "MULTIDB LOAD OK"

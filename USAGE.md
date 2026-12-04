# Usage — hot backup & hot restore on DozerDB 2026.10

Operational guide for the `neo4j-hot-backup` plugin on a multi-database DozerDB instance
(Neo4j Community 2026.10 + DozerDB plugin), as used in Docker. The server is **never
stopped**: backups run while writes commit, and restores take only the target database
offline for the duration of the file copy.

## 1. Install

1. Copy `neo4j-hot-backup-2026.10.2.0.jar` into the server's `plugins/` directory
   (DozerDB itself lives in `lib/` — the two do not interfere).
2. Configure the server:

   | Setting | Docker environment variable | Value |
   |---|---|---|
   | `server.backup.directory` | `NEO4J_server_backup_directory` | writable directory for `.dump` files, e.g. `/backups` |
   | `dbms.security.procedures.unrestricted` | `NEO4J_dbms_security_procedures_unrestricted` | must include **both** `backup.*` and `restore.*`, e.g. `apoc.*,backup.*,restore.*` |

   Without the unrestricted entries the procedures load but every call fails with
   `procedure restricted`. The jar must match the server version exactly — rebuild and
   rerun the tests for every Neo4j minor version.
3. Restart the server.

Docker example:

```bash
docker run -d --name dozerdb \
  -p 7474:7474 -p 7687:7687 \
  -e NEO4J_AUTH=neo4j/your-password \
  -e NEO4J_server_backup_directory=/backups \
  -e NEO4J_dbms_security_procedures_unrestricted='backup.*,restore.*' \
  -v "$PWD/plugins:/plugins:ro" \
  -v "$PWD/backups:/backups" \
  -v "$PWD/data:/data" -v "$PWD/logs:/logs" \
  graphstack/dozerdb:2026.10.2-1.2.1
```

To also get `neo4j-admin database backup` inside the container (§3), mount the same
jar into `lib/` as well:

```bash
  -v "$PWD/plugins/neo4j-hot-backup-2026.10.2.0.jar:/var/lib/neo4j/lib/neo4j-hot-backup-2026.10.2.0.jar" \
```

Do not mount it into `lib/` read-only: the container entrypoint `chown`s everything
under `/var/lib/neo4j`, and a read-only bind mount makes the server fail to start.

## 2. Procedures

All four are admin-only and return one row per database:
`database, path, bytes, millis, status`, where `status` is exactly one of
`ok`, `skipped: not available`, `failed: <message>`.

```cypher
CALL backup.database(name :: STRING)                      // one database
CALL backup.databaseTo(name :: STRING, fileName :: STRING) // fixed name or FIFO
CALL backup.all()                                          // every database, incl. system
CALL restore.database(name :: STRING, fileName :: STRING)  // hot restore, see §4
```

`backup.stream(name)` is the low-level streaming used by `neo4j-admin database backup`
(§3): one metadata row, then the archive body in ~1 MiB chunks, holding the store-copy
lock until the result is consumed.

- `backup.database` / `restore.database` **throw** on an unknown, stopped, or failing
  database; `backup.all()` never throws — check `status` on every row.
- Files are written to `server.backup.directory` as `<database>-<yyyyMMdd-HHmmss>.dump`.
  A second backup of the same database in the same second fails rather than overwrite.

## 3. Backup

```bash
# one database
docker exec dozerdb cypher-shell -u neo4j -p "$PW" \
  "CALL backup.database('app') YIELD path, status RETURN path, status"

# every database (system + neo4j + all DozerDB databases)
docker exec dozerdb cypher-shell -u neo4j -p "$PW" --format plain \
  "CALL backup.all() YIELD database, path, status RETURN database, path, status"
```

Check every row: `backup.all()` reports a failing database in its row and still returns
`ok` rows for the others. A backup job must fail if any row is not `ok`.

Writes keep committing during the backup. The dump contains every transaction committed
before the call and none closed after it — the restored copy is point-in-time consistent,
never a torn state.

### Stream straight to S3 (dump never touches disk)

```bash
mkfifo /backups/app.fifo
aws s3 cp - s3://bucket/app-$(date +%Y%m%d-%H%M%S).dump < /backups/app.fifo &
docker exec dozerdb cypher-shell -u neo4j -p "$PW" \
  "CALL backup.databaseTo('app', 'app.fifo')"
wait; rm /backups/app.fifo
```

Start the reader first; the procedure waits up to 60 s for it. The pipe is never deleted
by the plugin, not even on failure.


### neo4j-admin database backup (CLI)

The jar registers a real `neo4j-admin` subcommand when it is on the admin classpath
(`lib/`, see §1). It pulls consistent snapshots over Bolt, so the artifact lands where
the command runs — no shared volume with the server needed:

```bash
# one database
docker exec -e NEO4J_PASSWORD="$PW" dozerdb \
  neo4j-admin database backup --from=localhost:7687 --database=app --to-path=/cli-out

# every online database, including system
docker exec -e NEO4J_PASSWORD="$PW" dozerdb \
  neo4j-admin database backup --from=localhost:7687 --all --to-path=/cli-out
```

- `--user`/`--password` (or the `NEO4J_PASSWORD` environment variable) authenticate the
  Bolt connection; `--compress=false` writes uncompressed artifacts; `--database='*'`
  is the same as `--all`.
- Artifacts are native `<database>.backup` files — the same format Enterprise produces.
  `neo4j-admin database load <db> --from-path=<dir> --overwrite-destination=true`
  loads one into a stopped database: `STOP DATABASE <db>` / `START DATABASE <db>` (no
  `WAIT` — that clause is the enterprise gate; poll `SHOW DATABASE <db>` for the status).
  For a single database in a running server, `restore.database` (§4) does stop-copy-start
  in one call; the cold DR flow (§5) loads every artifact into a new store.

## 4. Hot restore (into the running server)

`restore.database(name, fileName)` reads `server.backup.directory/fileName` and, for the
target database only: stops it, replaces its files from the dump, starts it again.
Recovery replays the copied transaction log on that start. The server and every other
database keep serving throughout.

```bash
# restore app — invoked from any other database (here the default neo4j)
docker exec dozerdb cypher-shell -u neo4j -p "$PW" \
  "CALL restore.database('app', 'app-20261204-171942.dump') YIELD status, millis RETURN status, millis"

# restore the default neo4j database — must be invoked from system
docker exec dozerdb cypher-shell -u neo4j -p "$PW" -d system \
  "CALL restore.database('neo4j', 'neo4j-20261204-171942.dump') YIELD status, millis RETURN status, millis"
```

Rules:

- Invoke from a **different** database than the target. To restore `neo4j` (the default),
  use `-d system`; the default database is stoppable on DozerDB and comes back online
  after the restore.
- `system` cannot be hot-restored — it holds the catalog of every database. Restore it
  cold (§5).
- The dump must belong to the same database lineage (a dump of `app` restores onto `app`).
  Restoring another server's dumps requires the cold path, including `system.dump`.
- One restore per database at a time; concurrent calls for the same database serialize.
- During the copy the target rejects queries (`This database is not available`). Schedule
  accordingly; the offline window is the store copy + recovery time, not the whole call.

## 5. Cold restore / full disaster recovery

Use this for `system`, for a new server, or for cross-server DR. Stop the server first —
`neo4j-admin database load` refuses a database that is in use.

```bash
docker stop dozerdb
mkdir -p restore-in
cp backups/system-20261204-171942.dump restore-in/system.dump
cp backups/neo4j-20261204-171942.dump   restore-in/neo4j.dump
cp backups/app-20261204-171942.dump     restore-in/app.dump

# one load call per database; --all does not exist for `database load`
for db in system neo4j app; do
  docker run --rm -v "$PWD/restore-in:/from" -v "$PWD/data:/data" \
    graphstack/dozerdb:2026.10.2-1.2.1 \
    neo4j-admin database load "$db" --from-path=/from --overwrite-destination=true
done
docker start dozerdb   # recovery runs on first start
```

Load `system.dump` **together with** the user databases: the user databases live in the
system catalog, and a fresh system database does not know them, so their stores stay
unmounted without it.

`neo4j-admin database check` works only after that first start (it refuses a store with
an active transaction log). Order: load → start → stop → check.

## 6. Verification scripts

```bash
./mvnw test                    # unit + embedded integration tests
bash smoke/smoke-test.sh       # Docker: backup under load, cold load, recovery, consistency check
bash smoke/multidb-test.sh     # Docker: CREATE DATABASE, backup.all(), hot restores of app and
                               #         neo4j into the running server, cold restore of all three
bash smoke/multidb-load-test.sh # Docker: two loaded databases, backup.all() while both are under
                               #         write load, hot restore of one while the other serves,
                               #         cold restore + invariant checks on every database
bash smoke/cli-backup-test.sh  # Docker: neo4j-admin database backup -> database load -> start
                               #         recovery -> count
```


The Docker scripts need Docker and `graphstack/dozerdb:2026.10.2-1.2.1` (override with
`IMAGE=...`). They publish no ports and remove only the `nhb-*` containers they started.

## 7. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `There is no procedure with the name backup.database` | jar not in `plugins/`, or version mismatch with the server |
| `procedure restricted` | add `backup.*` **and** `restore.*` to `dbms.security.procedures.unrestricted` |
| `restore.database must be invoked from another database` | you called it while connected to the target; use `-d system` |
| `'CALL restore.database' is not allowed on the system database` | jar older than the `@SystemProcedure` fix — rebuild |
| `CREATE DATABASE app WAIT` fails | DozerDB does not support the `WAIT` clause; omit it (creation is synchronous) |
| restored database missing after cold restore | `system.dump` was not loaded with it (§5) |
| `no reader opened <path> within 60.0 s` | FIFO stream: start the reader (e.g. `aws s3 cp`) before the call |
| backup of one database `skipped: not available` | that database is stopped or failed; start it, or expect the row from `backup.all()` |
| `STOP/START DATABASE ... WAIT` fails with `not supported in community edition` | the `WAIT` clause is the enterprise gate, not `STOP`/`START` itself; omit it and poll `SHOW DATABASE <db> YIELD currentStatus` |

## 8. Limitations

- No differential/incremental backups: every dump is full (compressed ZSTD).
- Checkpoints are blocked on the target database while its store is copied (same as
  Enterprise online backup), and the kernel's store-file listing is held open for the same
  window so Lucene index snapshots cannot be deleted underneath the copy; transaction logs
  grow meanwhile — keep `db.tx_log.rotation.retention_policy` generous.
- The plugin uses internal kernel APIs (`org.neo4j.wal.*`, `StoreFileListing`,
  `TransactionIdStore`): rebuild and rerun the tests for every Neo4j minor version.
- `restore.database` from a FIFO/stream is not implemented; restore reads a regular file
  from `server.backup.directory`.
- `restore.database` stops the target, replaces its files, then starts it. If the dump is
  corrupt or from an incompatible lineage, recovery fails and the target stays unavailable;
  keep the dump and retry with a known-good one (the procedure has no rollback copy).
- `backup.all()` copies databases sequentially, not at one atomic point in time. Do not create
  or drop databases during the run if you intend to cold-restore the whole server: the
  `system.dump` catalog and the user-database dumps would disagree.
- The CLI implements backup only; restoring uses `restore.database` (§4) or
  `neo4j-admin database load` (§5).

## 9. Kubernetes

Run `backup.all()` from a CronJob (or a `backup-agent` sidecar container in the
StatefulSet pod, which shares the PVC and `localhost`). Requirements:

- `server.backup.directory` on a writable PVC (`fsGroup: 7474` — the container runs as
  the neo4j user), sized for one compressed copy per database; upload each dump to object
  storage and delete it after verifying the object size equals the `bytes` the procedure
  returned.
- The job **must check every row**: `backup.all()` exits successfully even when a database
  row is `failed` or `skipped: not available`. Any row that is not `ok` fails the job.
- `concurrencyPolicy: Forbid` and client/procedure timeouts above the worst-case backup
  duration: a slow run that overlaps the next serializes on the store-copy lock and can
  trip `dbms.timeout`.
- Health probes must be server-level (HTTP/Bolt), not tied to one database: a hot restore
  takes its target database offline for the duration of the copy, which would flap a
  database-scoped readiness probe.
- Do not overlap the backup cron with scheduled hot restores: a database being restored
  appears as `skipped: not available` in that run.
- `system` is backed up by `backup.all()` but can only be restored cold: scale the
  StatefulSet to zero, run a restore Job on the PVC (`neo4j-admin database load` for
  `system` plus every user database), scale up. Replicate `system.dump` off-cluster with
  the user dumps — user stores do not mount without its catalog.
- Per DozerDB upgrade: rebuild the plugin jar against the new Neo4j tag and rerun
  `./mvnw test` and both smoke tests before rolling the StatefulSet.

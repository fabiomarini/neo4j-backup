# neo4j-hot-backup

A Neo4j Community / DozerDB 2026.10 plugin that backs up a running database without stopping it.
It writes a standard `.dump` file that `neo4j-admin database load` reads, and ships a real
`neo4j-admin database backup` command that pulls snapshots over Bolt into native `.backup`
artifacts. Design:
[docs/superpowers/specs/2026-10-04-hot-backup-plugin-design.md](docs/superpowers/specs/2026-10-04-hot-backup-plugin-design.md).
Operational guide: [USAGE.md](USAGE.md).

## Install

1. Copy `neo4j-hot-backup-2026.10.2.0.jar` into `/plugins`.
2. Set `server.backup.directory` in `neo4j.conf`, or `NEO4J_server_backup_directory` in Docker.
   Default: `backups` under the Neo4j home (`/var/lib/neo4j/backups` in Docker). The directory
   must exist and be writable by Neo4j.
3. Allow the procedures to use kernel internals: add `backup.*` and `restore.*` to
   `dbms.security.procedures.unrestricted` (Docker: `NEO4J_dbms_security_procedures_unrestricted`,
   comma-separated with APOC's entries, e.g. `apoc.*,backup.*,restore.*`). Without it Neo4j loads the jar but
   reports the procedures as unavailable.
4. Restart Neo4j.

## Procedures

All four are admin-only.

```
CALL backup.database(name :: STRING)
  YIELD database, path, bytes, millis, status

CALL backup.databaseTo(name :: STRING, fileName :: STRING)
  YIELD database, path, bytes, millis, status

CALL backup.all()
  YIELD database, path, bytes, millis, status

CALL restore.database(name :: STRING, fileName :: STRING)
  YIELD database, path, bytes, millis, status
```

- `database`: database name.
- `path`: the file written, `<dir>/<database>-<yyyyMMdd-HHmmss>.dump` (for `backup.databaseTo`,
  `<dir>/<fileName>`).
- `bytes`: bytes written to the output, i.e. the compressed archive. For a regular file this equals
  the file size.
- `millis`: time taken.
- `status`: exactly one of `ok`, `skipped: not available`, `failed: <message>`. The last two
  have null `path`, `bytes` and `millis`.

`backup.all()` returns one row per database and never throws because one database failed or was
not started. The caller must check `status` on every row. `backup.database()` throws on a stopped,
unknown or failed database.

A second backup of the same database in the same second fails rather than overwrite the first.

### backup.databaseTo: fixed name, or streaming through a named pipe

`backup.databaseTo(name, fileName)` behaves like `backup.database` (one `ok` row, throws on
failure) but writes to `server.backup.directory/fileName`. `fileName` must be a plain file name:
empty, `.`, `..` or anything containing `/` or `\` is rejected before the database is touched.

- Target missing: a new regular file, as `backup.database` writes it (fsynced, deleted on failure).
- Target is an existing regular file: fails, nothing is overwritten.
- Target is an existing named pipe (FIFO) or other non-regular file: opened for writing only, no
  fsync, and never deleted, not even on failure. Whoever created the pipe owns it.

The pipe case lets a backup go straight to S3 without the dump ever touching the disk:

```
mkfifo /var/lib/neo4j/backups/neo4j.fifo
aws s3 cp - s3://bucket/neo4j-$(date +%Y%m%d-%H%M%S).dump < /var/lib/neo4j/backups/neo4j.fifo &
cypher-shell -u neo4j "CALL backup.databaseTo('neo4j', 'neo4j.fifo')"
wait; rm /var/lib/neo4j/backups/neo4j.fifo
```

Start the reader first. Opening a pipe for writing blocks until a reader has it open. The
procedure opens the output before the checkpoint and the store-copy lock, so checkpoints never
wait on it, and gives up after 60 s with `no reader opened <path> within 60.0 s`. If the
reader dies mid-stream the write fails with an I/O error (broken pipe) and the procedure throws;
the pipe is left in place.

## Restore

`neo4j-admin database load` looks for `<database>.dump` in `--from-path`, so rename or copy first:

```
cp backups/neo4j-20261004-120000.dump restore-in/neo4j.dump
neo4j-admin database load neo4j --from-path=restore-in --overwrite-destination=true
```

Stop the database (or the server) before loading over it.

Then start Neo4j on the loaded store. Recovery runs on that first start and replays the copied
transaction log. `neo4j-admin database check` works only after that: on a store that has not been
started it refuses with "Active logical log detected". So the order is load, start, stop, check.

For a full restore of a multi-database server (DozerDB's `CREATE DATABASE`), load `system.dump`
too: the user databases live in the system database's catalog, and a fresh system database does
not know them, so their stores stay unmounted without it.

### Hot restore (DozerDB multi-database)

`CALL restore.database(name, fileName)` restores `server.backup.directory/fileName` into the
**running** server: the target database is stopped, its files are replaced from the dump, and it
is started again — recovery replays the copied transaction log on that start. The server and the
other databases keep serving throughout; only the target is offline for the duration of the copy.

- Invoke it from a different database than the target, e.g. `cypher-shell -d system`.
- `system` cannot be hot-restored (it holds the catalog); restore it cold as above.
- The default `neo4j` database can be hot-restored while the server runs.
- The dump must belong to the same database lineage; restoring a different server's dumps needs
  the cold path (`system.dump` loaded together with the user databases).

### neo4j-admin database backup (CLI)

The same jar registers `neo4j-admin database backup` when it is also on the admin classpath
(mount it into `lib/`, not read-only — the container entrypoint chowns it). The command
authenticates over Bolt (`--user`/`--password` or `NEO4J_PASSWORD`), calls `backup.stream`,
and writes native `<database>.backup` artifacts (ZSTD, the Enterprise backup format) that
`neo4j-admin database load` accepts:

```
neo4j-admin database backup --from=host:7687 --database=app --to-path=/out
neo4j-admin database backup --from=host:7687 --all --to-path=/out   # every online database
```

Because the files travel over Bolt, the artifact lands wherever the command runs — no shared
volume with the server is needed. Restore still uses `restore.database` or `database load`.

## How consistency works

For each database:

1. Resolve the database and fail if it is not started.
2. Take the checkpoint mutex's store-copy lock with a checkpoint as the entry action. Every
   transaction committed before that checkpoint is now in the store files, and no checkpoint or
   log pruning can run until the lock is released. Transactions that commit during the copy are
   covered by the copied transaction log instead.
3. Archive the store files from the kernel's store-file listing, the same one Neo4j's own store
   copy uses. The listing stays open for the whole copy: it pins the current Lucene index
   snapshots, so index files are not deleted or changed while they are copied.
4. Only after every store file is written, read the position of the last closed transaction, then
   archive the transaction log files oldest first. The live log is copied only up to that
   position, not to end of file: on Linux the log file is preallocated and its tail is zeros.
   Reading the bound after the store copy is what makes the ordering safe: a dirty page can be
   evicted to disk during the copy without a checkpoint, so the copied log must include every
   transaction that could have touched a page already written.
5. Release the lock, finish the archive, fsync.

Writes keep committing throughout. When the restored database first starts, recovery replays the
copied log from the checkpoint, which repairs any page that reached disk during the copy.
Transactions closed after the log position was read are not in the backup.

## Build and test

```
./mvnw test                  # unit tests and the embedded integration test
bash smoke/smoke-test.sh     # Docker: dozerdb 2026.10.2-1.2.1, backup under load, load, start, count, check
bash smoke/multidb-test.sh   # Docker: multi-database backup.all(), hot restores, cold restore
bash smoke/multidb-load-test.sh # Docker: multi-database backup.all() + hot restore under sustained load
bash smoke/cli-backup-test.sh # Docker: neo4j-admin database backup -> database load -> start -> count
```

The smoke tests need Docker and the `graphstack/dozerdb:2026.10.2-1.2.1` image (override with
`IMAGE=...`). `smoke/multidb-test.sh` additionally checks DozerDB's multi-database feature:
`CREATE DATABASE`, `backup.all()` over all databases, and a full restore including `system.dump`.
`smoke/multidb-load-test.sh` keeps two DozerDB databases under sustained write load while
`backup.all()` runs, then hot-restores one database while the other keeps serving, and finally
cold-restores every dump and checks that each database's multi-record invariant is intact.
`smoke/cli-backup-test.sh` exercises the CLI end to end: `neo4j-admin database backup` over
Bolt, then `neo4j-admin database load` of the resulting `.backup` artifact.
They publish no ports and remove only the `nhb-*` containers they started.

## Versioning

The jar version is `2026.10.2.0`, matching the Neo4j tag it is built against (DozerDB releases are
named `<neo4j-tag>-<dozerdb-version>`). The plugin uses internal kernel APIs (`org.neo4j.wal.*`,
`StoreFileListing`, `TransactionIdStore`), so rebuild and rerun the tests for every Neo4j minor
version. The 5.26 LTS line lives in the pre-2026 history of this repository.

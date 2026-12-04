package com.phlow.neo4j.backup;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.logging.InternalLog;
import org.neo4j.wal.LogPosition;

/** Consistent online backup of one started database into a Dumper-compatible .dump file. */
public final class HotBackup {

    /** logBoundVersion/logBoundOffset: the live transaction log was archived up to this position. */
    public record Result(
            String database,
            Path path,
            long bytes,
            long millis,
            long checkpointAppendIndex,
            long logBoundVersion,
            long logBoundOffset) {}

    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");
    static final long PIPE_OPEN_WAIT_MILLIS = 60_000;

    private final Path backupDirectory;
    private final Clock clock;
    private final InternalLog log;
    private final long pipeOpenWaitMillis;

    public HotBackup(Path backupDirectory, Clock clock, InternalLog log) {
        this(backupDirectory, clock, log, PIPE_OPEN_WAIT_MILLIS);
    }

    /** pipeOpenWaitMillis: how long runTo waits for a reader to open a named pipe target. */
    HotBackup(Path backupDirectory, Clock clock, InternalLog log, long pipeOpenWaitMillis) {
        this.backupDirectory = backupDirectory;
        this.clock = clock;
        this.log = log;
        this.pipeOpenWaitMillis = pipeOpenWaitMillis;
    }

    static String fileName(String database, Instant now, ZoneId zone) {
        return database + "-" + STAMP.format(now.atZone(zone)) + ".dump";
    }

    /** Rejects anything but a plain file name: empty, ".", "..", or containing a slash or backslash. */
    static void validateFileName(String fileName) {
        if (fileName == null || fileName.isEmpty() || fileName.equals(".") || fileName.equals("..")
                || fileName.indexOf('/') >= 0 || fileName.indexOf('\\') >= 0) {
            throw new IllegalArgumentException(
                    "fileName must be a plain file name inside server.backup.directory, got: '" + fileName + "'");
        }
    }

    /** Steps 1 to 5 of the spec for one started database, into a new timestamped .dump file. */
    public Result run(GraphDatabaseAPI target) throws IOException {
        return run(target, null);
    }

    /**
     * Like {@link #run(GraphDatabaseAPI)}, into server.backup.directory/fileName. A missing target is
     * created as a regular file; an existing non-regular file (a named pipe) is written to and never
     * deleted; an existing regular file fails.
     */
    public Result runTo(GraphDatabaseAPI target, String fileName) throws IOException {
        validateFileName(fileName);
        return run(target, fileName);
    }

    private Result run(GraphDatabaseAPI target, String fixedFileName) throws IOException {
        // 1. Directory check, before touching the database.
        if (!Files.isDirectory(backupDirectory) || !Files.isWritable(backupDirectory)) {
            throw new IOException("server.backup.directory is not a writable directory: " + backupDirectory);
        }
        long started = System.nanoTime();
        String name =
                target.getDependencyResolver().resolveDependency(DatabaseLayout.class).getDatabaseName();

        // 2. Target archive.
        Path archive = backupDirectory.resolve(
                fixedFileName != null ? fixedFileName : fileName(name, clock.instant(), ZoneId.systemDefault()));
        log.info("Hot backup of '%s' started, target %s", name, archive);

        // Open the output before the checkpoint and the store-copy lock: opening a pipe waits for its
        // reader, and checkpoints must never wait on that.
        DumpArchiveWriter.Target output =
                DumpArchiveWriter.openTarget(archive, fixedFileName != null, pipeOpenWaitMillis);
        // A pipe is owned by whoever created it: never delete it.
        boolean archiveCreated = output.ownsFile();

        long bytes;
        long checkpointAppendIndex;
        LogPosition bound;

        // 3. Snapshot under the store-copy mutex; checkpoints stay blocked until it is closed.
        try (HotBackupSnapshot snapshot = HotBackupSnapshot.open(target, log)) {
            DumpArchiveWriter writer = new DumpArchiveWriter(output, snapshot.fileCount(), snapshot.contentBytes());
            try (writer) {
                snapshot.writeTo(writer);
            }
            bytes = writer.archiveBytes();
            checkpointAppendIndex = snapshot.checkpointAppendIndex();
            bound = snapshot.bound();
        } catch (IOException | RuntimeException | Error e) {
            try {
                output.channel().close(); // no-op if the writer already closed it
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            if (archiveCreated) {
                try {
                    Files.deleteIfExists(archive);
                } catch (IOException suppressed) {
                    e.addSuppressed(suppressed);
                }
            }
            throw e;
        }

        long millis = (System.nanoTime() - started) / 1_000_000;
        log.info("Hot backup of '%s' finished in %d ms, %s (%d bytes)", name, millis, archive, bytes);
        return new Result(name, archive, bytes, millis, checkpointAppendIndex, bound.getLogVersion(), bound.getByteOffset());
    }
}

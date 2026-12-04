package com.phlow.neo4j.backup;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.neo4j.common.DependencyResolver;
import org.neo4j.graphdb.Resource;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.io.fs.OutputStreamWritableChannel;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.kernel.database.Database;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.logging.InternalLog;
import org.neo4j.storageengine.api.ClosedTransactionMetadata;
import org.neo4j.storageengine.api.TransactionIdStore;
import org.neo4j.wal.LogFile;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.WALService;
import org.neo4j.wal.checkpoint.CheckPointer;
import org.neo4j.wal.checkpoint.CheckpointFile;
import org.neo4j.wal.checkpoint.SimpleTriggerInfo;
import org.neo4j.wal.checkpoint.StoreCopyCheckPointMutex;

/**
 * A consistent snapshot of one started database: store files, checkpoint files, and transaction logs
 * bounded at the last closed transaction, taken under the store-copy mutex. The mutex (and with it all
 * checkpoints of the database) stays held until close(), so the files listed here may only be read
 * while the snapshot is open.
 */
public final class HotBackupSnapshot implements Resource {

    static final long WHOLE_FILE = -1;

    /** One tar entry: root the entry name is relative to, the file (or directory), and its byte limit. */
    record Entry(Path root, Path path, long limit, boolean directory) {}

    private static final long CLOSE_WAIT_MILLIS = 60_000;
    private static final long CLOSE_POLL_MILLIS = 10;

    private final Resource lock;
    private final String database;
    private final byte[] storeId;
    private final UUID databaseId;
    private final Instant backupTime;
    private final long checkpointAppendIndex;
    private final long highestAppendIndex;
    private final LogPosition bound;
    private final List<Entry> entries;
    private final long fileCount;
    private final long contentBytes;
    private boolean closed;

    private HotBackupSnapshot(
            Resource lock,
            String database,
            byte[] storeId,
            UUID databaseId,
            Instant backupTime,
            long checkpointAppendIndex,
            long highestAppendIndex,
            LogPosition bound,
            List<Entry> entries)
            throws IOException {
        this.lock = lock;
        this.database = database;
        this.storeId = storeId;
        this.databaseId = databaseId;
        this.backupTime = backupTime;
        this.checkpointAppendIndex = checkpointAppendIndex;
        this.highestAppendIndex = highestAppendIndex;
        this.bound = bound;
        this.entries = entries;
        long files = 0;
        long bytes = 0;
        for (Entry e : entries) {
            if (!e.directory()) {
                files++;
                bytes += Files.size(e.path());
            }
        }
        this.fileCount = files;
        this.contentBytes = bytes;
    }

    /**
     * Checkpoints the database under the store-copy mutex, lists its store files through the kernel
     * (pinning their snapshots), and bounds the transaction logs at the last closed transaction.
     * The mutex is held on return; close() releases it.
     */
    static HotBackupSnapshot open(GraphDatabaseAPI target, InternalLog log) throws IOException {
        DependencyResolver deps = target.getDependencyResolver();
        Database database = deps.resolveDependency(Database.class);
        CheckPointer checkPointer = deps.resolveDependency(CheckPointer.class);
        DatabaseLayout layout = deps.resolveDependency(DatabaseLayout.class);
        TransactionIdStore txIdStore = deps.resolveDependency(TransactionIdStore.class);
        WALService wal = deps.resolveDependency(WALService.class);
        Path dbDir = layout.databaseDirectory();
        Path txDir = layout.getTransactionLogsDirectory();
        String name = layout.getDatabaseName();

        ByteArrayOutputStream storeIdOut = new ByteArrayOutputStream();
        database.getStoreId().serialize(new OutputStreamWritableChannel(storeIdOut));
        byte[] storeId = storeIdOut.toByteArray();
        UUID databaseId = target.databaseId().databaseId().uuid();
        Instant backupTime = Clock.systemUTC().instant();

        StoreCopyCheckPointMutex mutex = database.getStoreCopyCheckPointMutex();
        long[] appendIndex = new long[1];
        Resource lock = mutex.storeCopy(
                () -> appendIndex[0] = checkPointer.tryCheckPoint(new SimpleTriggerInfo("hot backup")));
        try {
            log.info("Hot backup of '%s': checkpoint done at append index %d", name, appendIndex[0]);
            List<Entry> entries = new ArrayList<>();

            // The kernel's listing, not a directory walk: Lucene deletes segment files at any time, and
            // keeping the iterator open pins its snapshots until the listing is complete.
            try (ResourceIterator<Path> listing =
                    database.getStoreFileListing().builder().excludeLogFiles().build()) {
                Set<Path> directories = new HashSet<>();
                entries.add(new Entry(dbDir, dbDir, WHOLE_FILE, true));
                directories.add(dbDir);
                while (listing.hasNext()) {
                    Path p = listing.next();
                    if (!p.startsWith(dbDir)) {
                        throw new IOException("Store file " + p + " is outside the database directory " + dbDir);
                    }
                    List<Path> parents = new ArrayList<>();
                    for (Path d = p.getParent(); d != null && !d.equals(dbDir); d = d.getParent()) {
                        parents.add(0, d);
                    }
                    for (Path d : parents) {
                        if (directories.add(d)) {
                            entries.add(new Entry(dbDir, d, WHOLE_FILE, true));
                        }
                    }
                    entries.add(new Entry(dbDir, p, WHOLE_FILE, false));
                }
            }

            LogFile logFile = wal.getLogFile();
            for (Path f : checkpointFiles(wal)) {
                entries.add(new Entry(txDir, f, WHOLE_FILE, false));
            }

            // Only now bound the logs: every page in the listed store belongs to a transaction committed
            // by now, and the closed position covers all of them.
            ClosedTransactionMetadata lastClosed = awaitClosed(txIdStore);
            LogPosition bound = lastClosed.logPosition();
            boolean boundWritten = false;
            for (Path f : transactionLogFiles(logFile)) {
                long version = logFile.getLogVersion(f);
                if (version < bound.getLogVersion()) {
                    entries.add(new Entry(txDir, f, WHOLE_FILE, false));
                } else if (version == bound.getLogVersion()) {
                    entries.add(new Entry(txDir, f, bound.getByteOffset(), false));
                    boundWritten = true;
                }
            }
            if (!boundWritten) {
                throw new IOException("Transaction log version " + bound.getLogVersion()
                        + " holding the last closed transaction is not among the log files in " + txDir);
            }
            log.info("Hot backup of '%s': transaction logs bounded at version %d offset %d (last closed tx %d)",
                    name, bound.getLogVersion(), bound.getByteOffset(), lastClosed.transactionId().id());

            return new HotBackupSnapshot(
                    lock,
                    name,
                    storeId,
                    databaseId,
                    backupTime,
                    appendIndex[0],
                    lastClosed.transactionId().appendIndex(),
                    bound,
                    entries);
        } catch (IOException | RuntimeException | Error e) {
            lock.close();
            throw e;
        }
    }

    /** Writes every entry into a .dump archive writer. Only valid while the snapshot is open. */
    void writeTo(DumpArchiveWriter writer) throws IOException {
        for (Entry e : entries) {
            if (e.directory()) {
                writer.addDirectory(e.root(), e.path());
            } else if (e.limit() == WHOLE_FILE) {
                writer.addFile(e.root(), e.path());
            } else {
                writer.addFile(e.root(), e.path(), e.limit());
            }
        }
    }

    List<Entry> entries() {
        return entries;
    }

    String database() {
        return database;
    }

    byte[] storeId() {
        return storeId;
    }

    UUID databaseId() {
        return databaseId;
    }

    Instant backupTime() {
        return backupTime;
    }

    long checkpointAppendIndex() {
        return checkpointAppendIndex;
    }

    long highestAppendIndex() {
        return highestAppendIndex;
    }

    LogPosition bound() {
        return bound;
    }

    long fileCount() {
        return fileCount;
    }

    long contentBytes() {
        return contentBytes;
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
            lock.close();
        }
    }

    /** Waits until every transaction committed so far is closed, then returns the last closed one. */
    private static ClosedTransactionMetadata awaitClosed(TransactionIdStore txIdStore) throws IOException {
        long committed = txIdStore.getLastCommittedTransactionId();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CLOSE_WAIT_MILLIS);
        while (txIdStore.getHighestGapFreeClosedTransactionId() < committed) {
            if (System.nanoTime() > deadline) {
                throw new IOException("Timed out after " + CLOSE_WAIT_MILLIS + " ms waiting for transaction "
                        + committed + " to close; last closed is " + txIdStore.getHighestGapFreeClosedTransactionId());
            }
            try {
                Thread.sleep(CLOSE_POLL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted waiting for transaction " + committed + " to close", e);
            }
        }
        return txIdStore.getHighestGapFreeClosedTransaction();
    }

    private static List<Path> checkpointFiles(WALService wal) throws IOException {
        CheckpointFile checkpointFile = wal.getCheckpointFile();
        return Arrays.stream(checkpointFile.getMatchedFiles())
                .sorted(Comparator.comparingLong(checkpointFile::getLogVersion))
                .toList();
    }

    private static List<Path> transactionLogFiles(LogFile logFile) throws IOException {
        return Arrays.stream(logFile.getMatchedFiles())
                .sorted(Comparator.comparingLong(logFile::getLogVersion))
                .toList();
    }
}

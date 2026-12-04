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
 * bounded at the last closed transaction. The store-copy mutex (and with it all checkpoints of the
 * database) stays held until close(), and the kernel's store-file listing stays open as well so the
 * Lucene index snapshots it pinned cannot be deleted while the files are copied.
 *
 * <p>The store files are listed at open(), but the transaction-log bound is only read after every
 * store file has been written. Writes keep committing during the copy and Neo4j can evict a dirty
 * page to disk at any time (independently of a checkpoint). Reading the bound after the store copy
 * guarantees that the copied logs cover every transaction whose pages may have reached the copied
 * store files; transactions that commit during the copy are either fully in the store, or fully in
 * the log, or both. Reading it earlier would let recovery miss a partially evicted transaction.
 */
public final class HotBackupSnapshot implements Resource {

    static final long WHOLE_FILE = -1;

    /** One tar entry: root the entry name is relative to, the file (or directory), and its byte limit. */
    record Entry(Path root, Path path, long limit, boolean directory) {}

    private static final long CLOSE_WAIT_MILLIS = 60_000;
    private static final long CLOSE_POLL_MILLIS = 10;

    private final Resource lock;
    /** Held open until close(): pins the index snapshots used by the store-file listing. */
    private final ResourceIterator<Path> listing;

    private final String database;
    private final byte[] storeId;
    private final UUID databaseId;
    private final Instant backupTime;
    private final long checkpointAppendIndex;
    private final List<Entry> storeEntries;
    private final long fileCount;
    private final long contentBytes;

    private final TransactionIdStore txIdStore;
    private final LogFile logFile;
    private final Path txDir;
    private final InternalLog log;

    private volatile List<Entry> logEntries;
    private volatile long highestAppendIndex;
    private volatile LogPosition bound;
    private boolean closed;

    private HotBackupSnapshot(
            Resource lock,
            ResourceIterator<Path> listing,
            String database,
            byte[] storeId,
            UUID databaseId,
            Instant backupTime,
            long checkpointAppendIndex,
            long highestAppendIndex,
            List<Entry> storeEntries,
            TransactionIdStore txIdStore,
            LogFile logFile,
            Path txDir,
            InternalLog log)
            throws IOException {
        this.lock = lock;
        this.listing = listing;
        this.database = database;
        this.storeId = storeId;
        this.databaseId = databaseId;
        this.backupTime = backupTime;
        this.checkpointAppendIndex = checkpointAppendIndex;
        this.highestAppendIndex = highestAppendIndex;
        this.storeEntries = storeEntries;
        this.txIdStore = txIdStore;
        this.logFile = logFile;
        this.txDir = txDir;
        this.log = log;

        long files = 0;
        long bytes = 0;
        for (Entry e : storeEntries) {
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
     * (pinning their snapshots), and leaves the transaction-log bound to be read after the store
     * files have been copied. The mutex is held on return; close() releases it.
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
        ResourceIterator<Path> listing = null;
        try {
            log.info("Hot backup of '%s': checkpoint done at append index %d", name, appendIndex[0]);
            List<Entry> entries = new ArrayList<>();

            // The kernel's listing, not a directory walk: Lucene deletes segment files at any time.
            // Keep the returned iterator open (do not close it after collecting the paths) for as long
            // as the snapshot is open: it holds the index snapshots that keep those files alive while
            // the archive is written.
            listing = database.getStoreFileListing().builder().excludeLogFiles().build();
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

            // Checkpoint files are immutable while the store-copy lock is held, so they can be listed
            // now. Transaction logs are listed later, once the store copy has finished.
            for (Path f : checkpointFiles(wal)) {
                entries.add(new Entry(txDir, f, WHOLE_FILE, false));
            }

            return new HotBackupSnapshot(
                    lock,
                    listing,
                    name,
                    storeId,
                    databaseId,
                    backupTime,
                    appendIndex[0],
                    // Provisional, for the streaming metadata row: the exact bound is read after the
                    // store copy in logEntries() and may be later.
                    txIdStore.getHighestGapFreeClosedTransaction().transactionId().appendIndex(),
                    entries,
                    txIdStore,
                    wal.getLogFile(),
                    txDir,
                    log);
        } catch (IOException | RuntimeException | Error e) {
            if (listing != null) {
                try {
                    listing.close();
                } catch (RuntimeException suppressed) {
                    e.addSuppressed(suppressed);
                }
            }
            lock.close();
            throw e;
        }
    }

    /**
     * Computes and returns the transaction-log entries. Must be called only after every store entry
     * has been written: the bound is the last closed transaction at this point, so the copied log
     * covers any page the store copy may have picked up. Idempotent; the first result is cached.
     */
    List<Entry> logEntries() throws IOException {
        List<Entry> computed = logEntries;
        if (computed != null) {
            return computed;
        }
        ClosedTransactionMetadata lastClosed = awaitClosed(txIdStore);
        LogPosition lastClosedPosition = lastClosed.logPosition();
        List<Entry> entries = new ArrayList<>();
        boolean boundWritten = false;
        for (Path f : transactionLogFiles(logFile)) {
            long version = logFile.getLogVersion(f);
            if (version < lastClosedPosition.getLogVersion()) {
                entries.add(new Entry(txDir, f, WHOLE_FILE, false));
            } else if (version == lastClosedPosition.getLogVersion()) {
                entries.add(new Entry(txDir, f, lastClosedPosition.getByteOffset(), false));
                boundWritten = true;
            }
        }
        if (!boundWritten) {
            throw new IOException("Transaction log version " + lastClosedPosition.getLogVersion()
                    + " holding the last closed transaction is not among the log files in " + txDir);
        }
        this.bound = lastClosedPosition;
        this.highestAppendIndex = lastClosed.transactionId().appendIndex();
        this.logEntries = entries;
        log.info("Hot backup of '%s': transaction logs bounded at version %d offset %d (last closed tx %d)",
                database, lastClosedPosition.getLogVersion(), lastClosedPosition.getByteOffset(),
                lastClosed.transactionId().id());
        return entries;
    }

    /** Writes every store entry, then the transaction-log entries. Only valid while the snapshot is open. */
    void writeTo(DumpArchiveWriter writer) throws IOException {
        for (Entry e : storeEntries) {
            write(writer, e);
        }
        // Only after the store files: the bound must cover every transaction whose pages may have
        // reached the copied store.
        for (Entry e : logEntries()) {
            write(writer, e);
        }
    }

    private static void write(DumpArchiveWriter writer, Entry e) throws IOException {
        if (e.directory()) {
            writer.addDirectory(e.root(), e.path());
        } else if (e.limit() == WHOLE_FILE) {
            writer.addFile(e.root(), e.path());
        } else {
            writer.addFile(e.root(), e.path(), e.limit());
        }
    }

    List<Entry> storeEntries() {
        return storeEntries;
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
            try {
                listing.close();
            } finally {
                lock.close();
            }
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

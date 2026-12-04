package com.phlow.neo4j.backup;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.neo4j.configuration.Config;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.dbms.archive.IncorrectFormat;
import org.neo4j.dbms.archive.Loader;
import org.neo4j.io.fs.DefaultFileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.logging.InternalLog;

/**
 * Hot restore of one database into a running DBMS: the target database is stopped, its files
 * replaced from a .dump written by the backup procedures, and it is started again — recovery
 * replays the copied transaction log on that start. The server itself never stops; the other
 * databases keep serving. Invoke from a different database than the target, e.g. system.
 */
public final class HotRestore {

    public record Result(String database, Path path, long bytes, long millis) {}

    private static final long STOP_WAIT_MILLIS = 120_000;
    private static final long START_WAIT_MILLIS = 600_000;
    private static final long POLL_MILLIS = 200;

    /** One restore per database at a time, across all procedure instances. */
    private static final ConcurrentHashMap<String, Object> LOCKS = new ConcurrentHashMap<>();

    private final DatabaseManagementService dbms;
    private final Config config;
    private final Path backupDirectory;
    private final InternalLog log;

    public HotRestore(
            DatabaseManagementService dbms, Config config, Path backupDirectory, InternalLog log) {
        this.dbms = dbms;
        this.config = config;
        this.backupDirectory = backupDirectory;
        this.log = log;
    }

    public Result run(String name, String fileName, String contextDatabase) throws IOException, IncorrectFormat {
        HotBackup.validateFileName(fileName);
        if (name == null || name.isEmpty()) {
            throw new IllegalArgumentException("name must be a database name");
        }
        if (name.indexOf('`') >= 0) {
            throw new IllegalArgumentException("database name must not contain a backtick: " + name);
        }
        if ("system".equals(name)) {
            throw new IllegalArgumentException("the system database cannot be hot-restored");
        }
        if (name.equals(contextDatabase)) {
            throw new IllegalArgumentException(
                    "restore.database must be invoked from another database than its target, e.g. system");
        }
        if (!dbms.listDatabases().contains(name)) {
            throw new IllegalArgumentException("unknown database: " + name);
        }
        Path archive = backupDirectory.resolve(fileName);
        if (!Files.isRegularFile(archive)) {
            throw new IOException("archive is not a regular file in server.backup.directory: " + archive);
        }

        Object lock = LOCKS.computeIfAbsent(name, k -> new Object());
        synchronized (lock) {
            return restore(name, archive);
        }
    }

    private Result restore(String name, Path archive) throws IOException, IncorrectFormat {
        long started = System.nanoTime();
        long bytes = Files.size(archive);
        DatabaseLayout layout = Neo4jLayout.of(config).databaseLayout(name);
        log.info("Hot restore of '%s' started from %s", name, archive);

        try {
            stop(name);
            deleteTree(layout.databaseDirectory());
            deleteTree(layout.getTransactionLogsDirectory());
            try (DefaultFileSystemAbstraction fs = new DefaultFileSystemAbstraction()) {
                new Loader(fs).load(layout, archive);
            }
            log.info("Hot restore of '%s': store loaded, starting", name);
        } catch (IOException | IncorrectFormat | RuntimeException e) {
            try {
                start(name); // best effort: bring the database back on its old (or partial) files
            } catch (RuntimeException | IOException back) {
                e.addSuppressed(back);
            }
            throw e;
        }
        start(name);
        long millis = (System.nanoTime() - started) / 1_000_000;
        log.info("Hot restore of '%s' finished in %d ms", name, millis);
        return new Result(name, archive, bytes, millis);
    }

    /** Stops the database, tolerating one that is already offline. */
    private void stop(String name) throws IOException {
        try {
            dbms.database("system").executeTransactionally("STOP DATABASE `" + name + "`");
        } catch (RuntimeException e) {
            if (!"offline".equals(status(name))) {
                throw e;
            }
        }
        awaitStatus(name, "offline", STOP_WAIT_MILLIS, "stop");
    }

    private void start(String name) throws IOException {
        dbms.database("system").executeTransactionally("START DATABASE `" + name + "`");
        awaitStatus(name, "online", START_WAIT_MILLIS, "start");
    }

    private String status(String name) {
        return dbms.database("system").executeTransactionally(
                "SHOW DATABASES YIELD name, currentStatus WHERE name = $name RETURN currentStatus",
                Map.of("name", name),
                r -> r.hasNext() ? (String) r.next().get("currentStatus") : null);
    }

    private void awaitStatus(String name, String want, long timeoutMillis, String phase) throws IOException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        String status = null;
        while (System.nanoTime() < deadline) {
            status = status(name);
            if (want.equals(status)) {
                return;
            }
            try {
                Thread.sleep(POLL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while waiting to " + phase + " database " + name, e);
            }
        }
        throw new IOException("Database " + name + " did not become " + want + " within "
                + timeoutMillis / 1000 + " s during " + phase + "; last status: " + status);
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
                if (exc != null) {
                    throw exc;
                }
                Files.delete(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }
}
